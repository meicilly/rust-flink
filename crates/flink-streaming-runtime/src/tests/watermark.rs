use super::SECOND as B;
use crate::{
    StatusWatermarkValve,
    WatermarkEvent::{self, Status},
    DEFAULT_INPUT as A,
};
use flink_core::{
    Watermark,
    WatermarkStatus::{Active, Idle},
};
use flink_network::InputChannelInfo;
use rh_common_error::{ErrorCode, Result};

fn mark(time: i64) -> WatermarkEvent {
    WatermarkEvent::Watermark(Watermark(time))
}

#[test]
fn active_minimum_excludes_idle_inputs_until_they_catch_up() -> Result<()> {
    let mut valve = StatusWatermarkValve::new([A, B]);
    assert_eq!(valve.current_watermark(), Watermark::UNINITIALIZED);
    assert_eq!(valve.input_watermark(A, Watermark(20))?, None);
    assert_eq!(valve.input_watermark(B, Watermark(5))?, Some(mark(5)));
    assert_eq!(valve.input_watermark(B, Watermark(4))?, None);
    assert_eq!(valve.input_watermark_status(B, Idle)?, [mark(20)]);
    assert!(!valve.is_idle());
    assert!(valve.input_watermark_status(B, Idle)?.is_empty());
    assert_eq!(valve.input_watermark(B, Watermark(100))?, None);
    assert!(valve.input_watermark_status(B, Active)?.is_empty());
    assert_eq!(valve.input_watermark(B, Watermark(18))?, None);
    assert_eq!(valve.input_watermark(A, Watermark(30))?, Some(mark(30)));
    assert_eq!(valve.input_watermark(B, Watermark(30))?, None);
    assert_eq!(valve.input_watermark(A, Watermark(50))?, None);
    assert_eq!(valve.input_watermark(B, Watermark(35))?, Some(mark(35)));
    assert_eq!(valve.current_watermark(), Watermark(35));
    Ok(())
}

#[test]
fn last_idle_input_flushes_highest_watermark_and_first_reactivation_wakes_output() -> Result<()> {
    let mut valve = StatusWatermarkValve::new([A, B]);
    valve.input_watermark(A, Watermark(7))?;
    valve.input_watermark(B, Watermark(22))?;
    assert!(valve.input_watermark_status(B, Idle)?.is_empty());
    assert_eq!(
        valve.input_watermark_status(A, Idle)?,
        [mark(22), Status(Idle)]
    );
    assert!(valve.is_idle());
    assert_eq!(valve.input_watermark(A, Watermark(55))?, None);
    assert_eq!(valve.input_watermark_status(A, Active)?, [Status(Active)]);
    assert!(!valve.is_idle());
    assert!(valve.input_watermark_status(B, Active)?.is_empty());
    assert!(valve.input_watermark_status(A, Active)?.is_empty());
    assert_eq!(valve.input_watermark(A, Watermark(23))?, None);
    assert_eq!(valve.input_watermark(B, Watermark(25))?, Some(mark(23)));
    Ok(())
}

#[test]
fn ending_a_gate_releases_the_minimum_and_rejects_further_input() -> Result<()> {
    let c = InputChannelInfo {
        gate_index: 1,
        channel_index: 0,
    };
    let mut valve = StatusWatermarkValve::new([A, B, c]);
    valve.input_watermark(A, Watermark(1))?;
    valve.input_watermark(B, Watermark(12))?;
    assert_eq!(valve.input_watermark(c, Watermark(5))?, Some(mark(1)));
    assert_eq!(valve.end_channel(A)?, [mark(5)]);
    assert_eq!(
        valve.input_watermark(A, Watermark(10)).unwrap_err().code,
        ErrorCode::Network
    );
    assert!(valve.input_watermark_status(A, Idle).is_err());
    assert!(valve.end_channel(A).is_err());
    assert!(valve.input_watermark_status(B, Idle)?.is_empty());
    assert_eq!(valve.end_channel(c)?, [Status(Idle)]);
    assert!(valve.end_channel(B)?.is_empty());
    Ok(())
}
