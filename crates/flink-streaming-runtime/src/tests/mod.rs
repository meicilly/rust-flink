use crate::StreamElement;
use flink_core::{StreamRecord, Watermark};
use flink_network::{BarrierOptions, CheckpointBarrier, InputChannelInfo};

mod async_execution;
mod channel;
mod keyed;
mod operators;
mod task;
mod watermark;
mod watermark_alignment;
mod window;

const SECOND: InputChannelInfo = InputChannelInfo {
    gate_index: 0,
    channel_index: 1,
};

fn barrier(id: u64) -> CheckpointBarrier {
    CheckpointBarrier {
        id,
        timestamp: 42,
        options: BarrierOptions::Aligned,
    }
}

fn record<T>(value: T, time: i64) -> StreamElement<T> {
    StreamElement::Record(StreamRecord::with_timestamp(value, time))
}

fn watermark<T>(time: i64) -> StreamElement<T> {
    StreamElement::Watermark(Watermark(time))
}
