use super::*;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    time::{timeout, Duration},
};

async fn connected(delimiter: char) -> Result<(SocketTextReader, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let source = SocketTextSource::new(listener.local_addr()?).with_delimiter(delimiter);
    let mut reader = source.create_reader()?;
    reader.start()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    reader.notify_no_more_splits()?;
    let (stream, _) = listener.accept().await?;
    Ok((reader, stream))
}

#[tokio::test]
async fn handles_chunked_utf8_crlf_empty_lines_and_a_final_partial_line() -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let source = SocketTextSource::new(listener.local_addr()?).with_max_retries(1);
        assert_eq!(source.boundedness(), Boundedness::ContinuousUnbounded);
        let mut enumerator = source.create_enumerator()?;
        enumerator.start()?;
        let mut reader = source.create_reader()?;
        let mut output = CollectingReaderOutput::new();
        enumerator.handle_split_request(2)?.assign_to(&mut reader)?;
        assert_eq!(reader.snapshot_state(0)?.len(), 1);
        reader.start()?;
        enumerator.handle_split_request(2)?.assign_to(&mut reader)?;
        let (mut stream, _) = listener.accept().await?;
        assert_eq!(
            reader.poll_next(&mut output)?,
            InputStatus::NothingAvailable
        );
        stream.write_all(b"first\r\npar\xf0\x9f").await?;
        assert_eq!(
            reader.poll_next_async(&mut output).await?,
            InputStatus::MoreAvailable
        );
        stream.write_all(b"\x8c\xb1t\r").await?;
        stream.write_all(b"\n\n").await?;
        // A record longer than the read buffer forces multiple reads even
        // when the OS coalesces all the writes above into one TCP segment.
        let long = "z".repeat(32 * 1024);
        stream.write_all(long.as_bytes()).await?;
        stream.write_all(b"\nlast").await?;
        stream.shutdown().await?;
        while reader.poll_next_async(&mut output).await? == InputStatus::MoreAvailable {}
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
        assert!(reader.snapshot_state(1)?.is_empty());
        assert_eq!(
            output
                .records
                .iter()
                .map(|r| r.value.as_str())
                .collect::<Vec<_>>(),
            ["first", "par🌱t", "", &long, "last"]
        );
        reader.close()?;
        enumerator.close()
    })
    .await
    .expect("socket source did not reach EOF")
}

#[tokio::test]
async fn multibyte_delimiter_and_no_phantom_record_after_trailing_delimiter() -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let (mut reader, mut stream) = connected('©').await?;
        let mut output = CollectingReaderOutput::new();
        // 'é' and '©' share a final UTF-8 byte.
        stream.write_all("café©x\r©©".as_bytes()).await?;
        stream.shutdown().await?;
        while reader.poll_next_async(&mut output).await? == InputStatus::MoreAvailable {}
        assert_eq!(
            output
                .records
                .iter()
                .map(|r| r.value.as_str())
                .collect::<Vec<_>>(),
            ["café", "x\r", ""]
        );
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
        Ok(())
    })
    .await
    .expect("socket source did not reach EOF")
}

#[tokio::test]
async fn invalid_utf8_is_reported_and_close_cancels_a_waiting_socket() -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let (mut reader, mut stream) = connected('|').await?;
        let mut output = CollectingReaderOutput::new();
        stream.write_all(b"ok|\xff|").await?;
        reader.poll_next_async(&mut output).await?;
        assert_eq!(output.records[0].value, "ok");
        assert_eq!(
            reader.poll_next_async(&mut output).await.unwrap_err().code,
            ErrorCode::Serialization
        );
        let (mut reader, _stream) = connected('\n').await?;
        reader.close()?;
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
        Ok(())
    })
    .await
    .expect("socket reader stalled")
}

#[test]
fn socket_split_is_exclusive_and_can_be_returned_after_restore() -> Result<()> {
    let source = SocketTextSource::new("127.0.0.1:0");
    let mut enumerator = source.create_enumerator()?;
    let SplitAssignment::Split(split) = enumerator.handle_split_request(3)? else {
        panic!("expected one socket split");
    };
    let mut restored = source.restore_enumerator(roundtrip(&enumerator.snapshot_state(1)?))?;
    assert_eq!(
        restored.handle_split_request(4)?,
        SplitAssignment::NoMoreSplits
    );
    assert!(restored.add_splits_back(vec![split.clone()], 4).is_err());
    restored.add_splits_back(vec![roundtrip(&split)], 3)?;
    assert_eq!(
        restored.handle_split_request(4)?,
        SplitAssignment::Split(split)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn connection_errors_stop_after_the_configured_retries() -> Result<()> {
    // An address without a port fails locally without probing an unused port.
    let source = SocketTextSource::new("missing-port").with_max_retries(2);
    let mut reader = source.create_reader()?;
    let mut output = CollectingReaderOutput::new();
    let start = tokio::time::Instant::now();
    reader.start()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let error = reader.poll_next_async(&mut output).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Network);
    assert_eq!(start.elapsed(), Duration::from_millis(200));
    assert!(output.records.is_empty());
    Ok(())
}
