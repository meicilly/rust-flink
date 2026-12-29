use crate::{
    WatermarkAlignmentController, WatermarkAlignmentCoordinator, WatermarkAlignmentEvent,
    WatermarkAlignmentParams, WatermarkEvent, WatermarkReport,
};
use flink_core::{
    Watermark,
    WatermarkStatus::{Active, Idle},
};
use rh_common_error::{ErrorCode, Result};
use std::time::Duration;

fn params(group: &str, drift: u64) -> WatermarkAlignmentParams {
    WatermarkAlignmentParams::with_default_interval(group, Duration::from_millis(drift)).unwrap()
}

fn active(time: i64) -> WatermarkReport {
    WatermarkReport {
        watermark: Watermark(time),
        status: Active,
    }
}

fn mark(time: i64) -> WatermarkEvent {
    WatermarkEvent::Watermark(Watermark(time))
}

fn limit(group: &str, time: i64) -> WatermarkAlignmentEvent {
    WatermarkAlignmentEvent {
        watermark_group: group.into(),
        max_watermark: Watermark(time),
    }
}

#[test]
fn parameters_validate_millisecond_ranges_and_supply_the_default_interval() -> Result<()> {
    let default = params("abc", 7);
    assert!(default.is_enabled());
    assert_eq!(default.watermark_group(), "abc");
    assert_eq!(
        default.max_allowed_watermark_drift(),
        Duration::from_millis(7)
    );
    assert_eq!(default.update_interval(), Duration::from_millis(1000));

    let ms = Duration::from_millis(1);
    assert_eq!(
        WatermarkAlignmentParams::new("g", ms, ms)?.update_interval(),
        ms
    );
    for (group, drift, interval) in [
        ("", ms, ms),
        ("  ", ms, ms),
        ("g", Duration::ZERO, ms),
        ("g", ms, Duration::ZERO),
        ("g", Duration::from_nanos(1), ms),
        ("g", Duration::MAX, ms),
        ("g", ms, Duration::MAX),
    ] {
        assert_eq!(
            WatermarkAlignmentParams::new(group, drift, interval)
                .unwrap_err()
                .code,
            ErrorCode::Config
        );
    }
    assert!(!params("g", i64::MAX as u64).is_enabled());
    Ok(())
}

#[test]
fn only_ahead_splits_pause_and_catching_up_to_the_limit_resumes_them() -> Result<()> {
    let p = params("orders", 5);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    let mut reader = WatermarkAlignmentController::new(p.clone());
    for (id, time) in [("slow", 10), ("equal", 15), ("fast", 20)] {
        coordinator.register(&p, id);
        reader.register_split(id);
        assert!(reader.on_split_event(id, mark(time))?.is_empty());
        coordinator.report_watermark(&p, id, reader.split_report(id)?)?;
    }
    let event = coordinator.alignment_event(&p).unwrap();
    assert_eq!(event, limit("orders", 15));
    let diff = reader.handle_event(&event);
    assert_eq!(diff.splits_to_pause, ["fast"]);
    assert!(diff.splits_to_resume.is_empty());
    assert!(reader.handle_event(&event).is_empty());
    assert!(!reader.can_consume("fast"));
    assert!(reader.can_consume("equal"));
    assert!(reader.can_consume("slow"));

    reader.on_split_event("slow", mark(15))?;
    let event = coordinator
        .report_watermark(&p, "slow", reader.split_report("slow")?)?
        .unwrap();
    assert_eq!(event, limit("orders", 20));
    let diff = reader.handle_event(&event);
    assert_eq!(diff.splits_to_resume, ["fast"]);
    assert!(diff.splits_to_pause.is_empty());
    assert!(reader.can_consume("fast"));
    assert!(reader.paused_splits().is_empty());

    // Crossing the limit locally takes effect before the next announcement.
    assert_eq!(
        reader.on_split_event("fast", mark(21))?.splits_to_pause,
        ["fast"]
    );
    assert!(reader.on_split_event("fast", mark(21))?.is_empty());
    assert!(reader.on_split_event("fast", mark(9))?.is_empty());
    assert_eq!(reader.split_report("fast")?, active(21));
    assert!(!reader.can_consume("fast"));
    Ok(())
}

#[test]
fn idleness_releases_the_minimum_and_reactivation_can_lower_the_limit() -> Result<()> {
    let p = params("g", 1);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    let mut reader = WatermarkAlignmentController::new(p.clone());
    for (id, time) in [("fast", 44), ("slow", 42)] {
        coordinator.register(&p, id);
        reader.register_split(id);
        reader.on_split_event(id, mark(time))?;
        coordinator.report_watermark(&p, id, reader.split_report(id)?)?;
    }
    reader.handle_event(&coordinator.alignment_event(&p).unwrap());
    assert!(!reader.can_consume("fast"));

    reader.on_split_event("slow", WatermarkEvent::Status(Idle))?;
    let idle = reader.split_report("slow")?;
    let event = coordinator.report_watermark(&p, "slow", idle)?.unwrap();
    assert_eq!(event, limit("g", 45));
    assert_eq!(reader.handle_event(&event).splits_to_resume, ["fast"]);
    assert!(reader.can_consume("slow"));
    assert_eq!(coordinator.report_watermark(&p, "slow", idle)?, None);

    reader.on_split_event("slow", WatermarkEvent::Status(Active))?;
    let event = coordinator
        .report_watermark(&p, "slow", reader.split_report("slow")?)?
        .unwrap();
    assert_eq!(event, limit("g", 43));
    assert_eq!(reader.handle_event(&event).splits_to_pause, ["fast"]);

    // A paused split remains active until it explicitly declares idleness.
    assert_eq!(reader.split_report("fast")?, active(44));
    let diff = reader.on_split_event("fast", WatermarkEvent::Status(Idle))?;
    assert_eq!(diff.splits_to_resume, ["fast"]);
    coordinator.report_watermark(&p, "fast", reader.split_report("fast")?)?;
    let all_idle = coordinator.report_watermark(&p, "slow", idle)?.unwrap();
    assert_eq!(coordinator.min_active_watermark("g"), None);
    assert_eq!(all_idle.max_watermark, Watermark::MAX_WATERMARK);
    reader.handle_event(&all_idle);
    assert_eq!(reader.max_allowed_watermark(), Watermark::MAX_WATERMARK);
    Ok(())
}

#[test]
fn groups_are_isolated_and_sources_can_share_a_minimum_with_distinct_drifts() -> Result<()> {
    let a = params("a", 10);
    let b = params("b", 15);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    coordinator.register(&a, "source-0");
    coordinator.register(&b, "source-0");
    let bound_a = coordinator
        .report_watermark(&a, "source-0", active(0))?
        .unwrap();
    let bound_b = coordinator
        .report_watermark(&b, "source-0", active(100))?
        .unwrap();
    assert_eq!(bound_a, limit("a", 10));
    assert_eq!(bound_b, limit("b", 115));
    assert_eq!(
        coordinator.max_allowed_watermark(&params("a", 30)),
        Watermark(30)
    );

    let mut reader = WatermarkAlignmentController::new(b.clone());
    reader.register_split("split");
    reader.on_split_event("split", mark(100))?;
    reader.handle_event(&bound_b);
    assert!(reader.handle_event(&bound_a).is_empty());
    assert_eq!(reader.max_allowed_watermark(), Watermark(115));
    assert!(reader.can_consume("split"));
    coordinator.unregister(&a, "source-0")?;
    assert_eq!(coordinator.alignment_event(&a), None);
    assert_eq!(coordinator.alignment_event(&b), Some(bound_b));
    Ok(())
}

#[test]
fn disabled_alignment_never_reports_or_pauses() -> Result<()> {
    let p = WatermarkAlignmentParams::disabled();
    assert!(!p.is_enabled());
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    coordinator.register(&p, "s");
    assert_eq!(coordinator.report_watermark(&p, "s", active(0))?, None);
    assert_eq!(coordinator.alignment_event(&p), None);

    let mut reader = WatermarkAlignmentController::new(p);
    reader.register_split("s");
    assert!(reader.handle_event(&limit("", i64::MIN)).is_empty());
    assert!(reader.on_split_event("s", mark(i64::MAX))?.is_empty());
    assert_eq!(reader.current_report(), None);
    assert!(reader.can_consume("s"));
    assert!(reader.paused_splits().is_empty());
    Ok(())
}

#[test]
fn an_explicit_minimum_and_saturating_maximum_are_distinct_from_no_report() -> Result<()> {
    let p = params("g", 10);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    assert_eq!(coordinator.alignment_event(&p), None);
    coordinator.register(&p, "s");
    assert_eq!(coordinator.min_active_watermark("g"), None);
    assert_eq!(
        coordinator.max_allowed_watermark(&p),
        Watermark::MAX_WATERMARK
    );
    for (mark, expected) in [
        (i64::MIN, i64::MIN + 10),
        (-12, -2),
        (i64::MAX - 10, i64::MAX),
        (i64::MAX - 1, i64::MAX),
        (i64::MAX, i64::MAX),
    ] {
        coordinator.report_watermark(&p, "s", active(mark))?;
        assert_eq!(coordinator.min_active_watermark("g"), Some(Watermark(mark)));
        assert_eq!(coordinator.max_allowed_watermark(&p), Watermark(expected));
    }
    Ok(())
}

#[test]
fn reset_and_unregister_release_only_their_own_contribution() -> Result<()> {
    let p = params("g", 10);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    for (id, time) in [("a", 1), ("b", 1), ("c", 100)] {
        coordinator.register(&p, id);
        coordinator.report_watermark(&p, id, active(time))?;
    }
    coordinator.register(&p, "b");
    assert_eq!(coordinator.reset_participant(&p, "a")?, None);
    assert_eq!(coordinator.min_active_watermark("g"), Some(Watermark(1)));
    assert_eq!(coordinator.unregister(&p, "b")?, Some(limit("g", 110)));
    assert_eq!(
        coordinator
            .report_watermark(&p, "b", active(0))
            .unwrap_err()
            .code,
        ErrorCode::State
    );
    assert_eq!(
        coordinator.report_watermark(&p, "a", active(-5))?,
        Some(limit("g", 5))
    );
    assert_eq!(
        coordinator.reset_participant(&p, "a")?,
        Some(limit("g", 110))
    );
    assert_eq!(
        coordinator.reset_participant(&p, "c")?,
        Some(limit("g", i64::MAX))
    );
    assert_eq!(coordinator.min_active_watermark("g"), None);
    coordinator.unregister(&p, "a")?;
    coordinator.unregister(&p, "c")?;
    assert_eq!(coordinator.alignment_event(&p), None);
    assert!(coordinator.unregister(&p, "a").is_err());
    Ok(())
}

#[test]
fn coordinator_replaces_snapshots_in_arrival_order() -> Result<()> {
    let p = params("g", 1);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    for id in ["0", "1", "2"] {
        coordinator.register(&p, id);
    }
    // SourceCoordinatorAlignmentTest.testWatermarkAggregator includes 12 -> 9.
    for (id, time, expected_min) in [
        ("0", 10, 10),
        ("1", 12, 10),
        ("2", 13, 10),
        ("1", 9, 9),
        ("1", i64::MAX, 10),
        ("1", 8, 8),
        ("1", 20, 10),
        ("0", 23, 13),
        ("2", 22, 20),
    ] {
        coordinator.report_watermark(&p, id, active(time))?;
        assert_eq!(coordinator.report_watermark(&p, id, active(time))?, None);
        assert_eq!(
            coordinator.min_active_watermark("g"),
            Some(Watermark(expected_min))
        );
    }
    Ok(())
}

#[test]
fn finishing_and_resetting_paused_splits_clear_pause_state() -> Result<()> {
    let mut reader = WatermarkAlignmentController::new(params("g", 2));
    for id in ["b", "a"] {
        reader.register_split(id);
        reader.on_split_event(id, mark(8))?;
    }
    assert_eq!(
        reader.handle_event(&limit("g", 7)).splits_to_pause,
        ["a", "b"]
    );
    reader.register_split("a");
    assert_eq!(reader.paused_splits().len(), 2);
    assert_eq!(reader.reset_split("a")?.splits_to_resume, ["a"]);
    assert_eq!(
        reader.split_report("a")?.watermark,
        Watermark::UNINITIALIZED
    );
    assert!(reader.can_consume("a"));
    assert!(reader.on_split_event("a", mark(6))?.is_empty());
    reader.unregister_split("b")?;
    assert!(!reader.can_consume("b"));
    assert!(reader.paused_splits().is_empty());
    assert!(reader.on_split_event("b", mark(99)).is_err());
    assert!(reader.unregister_split("b").is_err());
    assert!(reader.handle_event(&limit("g", 100)).is_empty());
    reader.register_split("b");
    assert!(reader.can_consume("b"));
    assert_eq!(
        reader.split_report("b")?.watermark,
        Watermark::UNINITIALIZED
    );
    Ok(())
}

#[test]
fn subtask_reports_are_monotonic_and_paused_splits_still_contribute() -> Result<()> {
    let mut reader = WatermarkAlignmentController::new(params("g", 2));
    assert_eq!(reader.current_report(), None);
    reader.register_split("a");
    reader.register_split("b");
    reader.on_split_event("a", mark(50))?;
    assert_eq!(reader.current_report(), None);
    reader.on_split_event("b", mark(20))?;
    assert_eq!(reader.current_report(), Some(active(20)));
    reader.handle_event(&limit("g", 30));
    reader.on_split_event("b", mark(60))?;
    assert_eq!(reader.paused_splits().len(), 2);
    assert_eq!(reader.current_report(), Some(active(50)));
    reader.on_split_event("a", WatermarkEvent::Status(Idle))?;
    assert_eq!(reader.current_report(), Some(active(60)));
    reader.on_split_event("b", WatermarkEvent::Status(Idle))?;
    assert_eq!(
        reader.current_report(),
        Some(WatermarkReport {
            watermark: Watermark::MAX_WATERMARK,
            status: Idle,
        })
    );
    let diff = reader.on_split_event("a", WatermarkEvent::Status(Active))?;
    assert_eq!(diff.splits_to_pause, ["a"]);
    reader.register_split("c");
    reader.on_split_event("c", mark(1))?;
    assert_eq!(reader.current_report(), Some(active(60)));
    Ok(())
}

#[test]
fn subtask_can_report_while_waiting_for_another_source() -> Result<()> {
    let p = params("g", 5);
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    let mut fast = WatermarkAlignmentController::new(p.clone());
    let mut slow = WatermarkAlignmentController::new(p.clone());
    for (id, reader, time) in [("left/0", &mut fast, 100), ("right/0", &mut slow, 10)] {
        coordinator.register(&p, id);
        reader.register_split("0");
        reader.on_split_event("0", mark(time))?;
        coordinator.report_watermark(&p, id, reader.current_report().unwrap())?;
    }
    let event = coordinator.alignment_event(&p).unwrap();
    fast.handle_event(&event);
    slow.handle_event(&event);
    assert!(fast.should_wait_for_alignment());
    assert!(!slow.should_wait_for_alignment());
    assert_eq!(fast.current_report(), Some(active(100)));

    for (status, waiting) in [(Idle, false), (Active, true)] {
        slow.on_split_event("0", WatermarkEvent::Status(status))?;
        let event = coordinator
            .report_watermark(&p, "right/0", slow.current_report().unwrap())?
            .unwrap();
        fast.handle_event(&event);
        assert_eq!(fast.should_wait_for_alignment(), waiting);
        assert_eq!(fast.can_consume("0"), !waiting);
    }
    assert_eq!(slow.current_report(), Some(active(10)));
    Ok(())
}

#[test]
fn periodic_announcements_reach_newly_ready_readers_and_can_be_cancelled() -> Result<()> {
    use crate::{ProcessingTimeService, TestProcessingTimeService};
    use std::sync::mpsc;

    let mut clock = TestProcessingTimeService::default();
    clock.set_current_time(100)?;
    let disabled = WatermarkAlignmentParams::disabled();
    assert_eq!(
        disabled.schedule_updates(&mut clock, Box::new(|_| unreachable!()))?,
        None
    );

    let p =
        WatermarkAlignmentParams::new("g", Duration::from_millis(5), Duration::from_millis(10))?;
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    coordinator.register(&p, "reader");
    assert_eq!(coordinator.alignment_event(&p), None);
    let mut reader = WatermarkAlignmentController::new(p.clone());
    reader.register_split("a");
    reader.on_split_event("a", mark(7))?;
    coordinator.report_watermark(&p, "reader", reader.current_report().unwrap())?;

    let (tx, rx) = mpsc::channel();
    let source = p.clone();
    let timer = p
        .schedule_updates(
            &mut clock,
            Box::new(move |time| {
                tx.send((time, coordinator.alignment_event(&source)))
                    .unwrap();
                Ok(())
            }),
        )?
        .unwrap();
    clock.advance(9)?;
    assert!(rx.try_recv().is_err());
    clock.advance(11)?;
    assert_eq!(rx.try_recv().unwrap(), (110, Some(limit("g", 12))));
    assert_eq!(rx.try_recv().unwrap(), (120, Some(limit("g", 12))));
    assert!(clock.cancel_timer(timer));
    clock.advance(10)?;
    assert!(rx.try_recv().is_err());
    Ok(())
}
