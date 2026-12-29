use super::error_code;
use crate::*;
use std::sync::Mutex;
use std::time::Instant;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn callbacks_are_fifo_on_one_thread_and_context_does_not_leak() -> Result<()> {
    let executor = TokioMainThreadExecutor::new(64)?;
    let other = TokioMainThreadExecutor::new(1)?;
    assert!(!executor.is_main_thread());
    let records = Arc::new(Mutex::new(Vec::new()));
    for i in 0..32 {
        let (here, there, records) = (executor.clone(), other.clone(), records.clone());
        executor.execute(Box::new(move || {
            records.lock().unwrap().push((
                i,
                thread::current().id(),
                here.is_main_thread(),
                there.is_main_thread(),
            ));
        }))?;
    }
    let here = executor.clone();
    let (send, receive) = oneshot::channel();
    let owner = executor
        .call(move || {
            let id = thread::current().id();
            assert!(here.is_main_thread());
            tokio::spawn(async move {
                let _ = send.send((thread::current().id(), here.is_main_thread()));
            });
            Ok(id)
        })
        .await?;
    assert_ne!(owner, thread::current().id());
    assert_eq!(
        timeout(LIMIT, receive).await.unwrap().unwrap(),
        (owner, false)
    );
    assert!(!executor.is_main_thread());
    assert_eq!(
        *records.lock().unwrap(),
        (0..32).map(|i| (i, owner, true, false)).collect::<Vec<_>>()
    );
    executor.close().await?;
    other.close().await
}

#[tokio::test]
async fn full_mailbox_backpressures_calls_and_close_drains_accepted_messages() -> Result<()> {
    assert_eq!(
        error_code(TokioMainThreadExecutor::new(0)),
        ErrorCode::Config
    );
    assert_eq!(
        error_code(TokioMainThreadExecutor::new(usize::MAX)),
        ErrorCode::Config
    );
    let executor = TokioMainThreadExecutor::new(1)?;
    let (entered, entered_rx) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    executor.execute(Box::new(move || {
        entered.send(()).unwrap();
        gate.recv_timeout(LIMIT).unwrap();
    }))?;
    entered_rx.await.unwrap();
    let (done, drained) = oneshot::channel();
    executor.execute(Box::new(move || {
        done.send(7).unwrap();
    }))?;
    assert_eq!(
        error_code(executor.execute(Box::new(|| {}))),
        ErrorCode::Backpressure
    );
    assert_eq!(
        error_code(executor.call(|| Ok(1)).await),
        ErrorCode::Backpressure
    );
    let mut close = Box::pin(executor.close());
    tokio::select! {
        biased;
        result = &mut close => panic!("premature shutdown: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    assert_eq!(
        error_code(executor.execute(Box::new(|| {}))),
        ErrorCode::Cancelled
    );
    release.send(()).unwrap();
    timeout(LIMIT, close).await.unwrap()?;
    assert_eq!(drained.await.unwrap(), 7);
    executor.close().await?;
    assert_eq!(
        error_code(executor.call(|| Ok(1)).await),
        ErrorCode::Cancelled
    );
    assert_eq!(
        error_code(executor.schedule(Duration::ZERO, Box::new(|| {}))),
        ErrorCode::Cancelled
    );
    Ok(())
}

#[tokio::test]
async fn schedule_posts_back_to_the_mailbox_and_does_not_block_immediate_calls() -> Result<()> {
    let executor = TokioMainThreadExecutor::new(4)?;
    let owner = executor.call(|| Ok(thread::current().id())).await?;
    let (tx, rx) = oneshot::channel();
    let here = executor.clone();
    let start = Instant::now();
    let delay = Duration::from_millis(25);
    executor.schedule(
        delay,
        Box::new(move || {
            tx.send((
                start.elapsed(),
                thread::current().id(),
                here.is_main_thread(),
            ))
            .unwrap();
        }),
    )?;
    assert_eq!(executor.call(|| Ok(42)).await?, 42);
    let (elapsed, thread, main) = timeout(LIMIT, rx).await.unwrap().unwrap();
    assert!(elapsed >= delay);
    assert_eq!(thread, owner);
    assert!(main);
    executor.close().await
}

#[tokio::test]
async fn pending_timers_are_bounded_and_cancelled_at_shutdown() -> Result<()> {
    let executor = TokioMainThreadExecutor::new(1)?;
    let (tx, rx) = oneshot::channel();
    executor.schedule(
        Duration::from_secs(1000),
        Box::new(move || {
            tx.send(()).unwrap();
        }),
    )?;
    assert_eq!(
        error_code(executor.schedule(Duration::ZERO, Box::new(|| {}))),
        ErrorCode::Backpressure
    );
    assert_eq!(
        error_code(executor.schedule(Duration::MAX, Box::new(|| {}))),
        ErrorCode::Config
    );
    assert_eq!(executor.call(|| Ok(5)).await?, 5);
    let (a, b) = timeout(LIMIT, async {
        tokio::join!(executor.close(), executor.close())
    })
    .await
    .unwrap();
    a?;
    b?;
    assert!(rx.await.is_err());
    Ok(())
}

#[tokio::test]
async fn application_errors_and_panics_do_not_lose_later_messages() -> Result<()> {
    let executor = TokioMainThreadExecutor::new(4)?;
    let result = executor
        .call::<()>(|| Err(RhError::new(ErrorCode::Checkpoint, "rejected")))
        .await;
    assert_eq!(error_code(result), ErrorCode::Checkpoint);
    assert_eq!(
        error_code(executor.call::<()>(|| panic!("callback failure")).await),
        ErrorCode::Cancelled
    );
    assert_eq!(executor.call(|| Ok(5)).await?, 5);
    executor.close().await
}

#[tokio::test]
async fn due_timer_occupies_a_mailbox_slot_while_a_callback_is_busy() -> Result<()> {
    let executor = TokioMainThreadExecutor::new(1)?;
    let (started, running) = oneshot::channel();
    let (release, blocked) = mpsc::channel();
    executor.execute(Box::new(move || {
        started.send(()).unwrap();
        blocked.recv_timeout(LIMIT).unwrap();
    }))?;
    running.await.unwrap();
    let (done, mut timer) = oneshot::channel();
    let handle = executor.clone();
    executor.schedule(
        Duration::from_millis(5),
        Box::new(move || {
            done.send(handle.is_main_thread()).unwrap();
        }),
    )?;
    // The one timer permit is returned only once the message was posted.
    timeout(LIMIT, async {
        loop {
            match executor.schedule(Duration::from_secs(60), Box::new(|| {})) {
                Ok(()) => break,
                Err(e) => assert_eq!(e.code, ErrorCode::Backpressure),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        error_code(executor.execute(Box::new(|| {}))),
        ErrorCode::Backpressure
    );
    assert!(timer.try_recv().is_err());
    release.send(()).unwrap();
    executor.close().await?;
    assert!(timer.await.unwrap());
    Ok(())
}
