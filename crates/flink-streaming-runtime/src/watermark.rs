//! Flink's StatusWatermarkValve, including re-alignment after idleness.
use flink_core::{Watermark, WatermarkStatus};
use flink_network::InputChannelInfo;
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkEvent {
    Watermark(Watermark),
    Status(WatermarkStatus),
}

pub struct StatusWatermarkValve {
    channels: BTreeMap<InputChannelInfo, (Watermark, WatermarkStatus)>,
    aligned: BTreeSet<(Watermark, InputChannelInfo)>,
    active: usize,
    last: Watermark,
}

impl StatusWatermarkValve {
    pub fn new(channels: impl IntoIterator<Item = InputChannelInfo>) -> Self {
        let channels: BTreeMap<_, _> = channels
            .into_iter()
            .map(|c| (c, (Watermark::UNINITIALIZED, WatermarkStatus::Active)))
            .collect();
        Self {
            active: channels.len(),
            aligned: channels
                .keys()
                .map(|&c| (Watermark::UNINITIALIZED, c))
                .collect(),
            channels,
            last: Watermark::UNINITIALIZED,
        }
    }
    pub fn current_watermark(&self) -> Watermark {
        self.last
    }
    pub fn is_idle(&self) -> bool {
        self.active == 0
    }

    fn advance(&mut self, target: Option<Watermark>) -> Option<WatermarkEvent> {
        let mark = target.filter(|&mark| mark > self.last)?;
        self.last = mark;
        Some(WatermarkEvent::Watermark(mark))
    }
    fn minimum(&mut self) -> Option<WatermarkEvent> {
        self.advance(self.aligned.first().map(|x| x.0))
    }
    pub fn input_watermark(
        &mut self,
        channel: InputChannelInfo,
        mark: Watermark,
    ) -> Result<Option<WatermarkEvent>> {
        let (previous, status) = self
            .channels
            .get_mut(&channel)
            .ok_or_else(unknown_channel)?;
        if *status == WatermarkStatus::Idle || mark <= *previous {
            return Ok(None);
        }
        self.aligned.remove(&(*previous, channel));
        *previous = mark;
        if mark >= self.last {
            self.aligned.insert((mark, channel));
        }
        Ok(self.minimum())
    }
    pub fn input_watermark_status(
        &mut self,
        channel: InputChannelInfo,
        status: WatermarkStatus,
    ) -> Result<Vec<WatermarkEvent>> {
        let (mark, previous) = self
            .channels
            .get_mut(&channel)
            .ok_or_else(unknown_channel)?;
        if *previous == status {
            return Ok(Vec::new());
        }
        *previous = status;
        let mark = *mark;
        let mut events = Vec::new();
        match status {
            WatermarkStatus::Active => {
                if mark >= self.last {
                    self.aligned.insert((mark, channel));
                }
                if self.active == 0 {
                    events.push(WatermarkEvent::Status(status));
                }
                self.active += 1;
            }
            WatermarkStatus::Idle => {
                self.aligned.remove(&(mark, channel));
                self.active -= 1;
                if mark == self.last {
                    if self.active == 0 {
                        let max = self.channels.values().map(|x| x.0).max();
                        events.extend(self.advance(max));
                    } else {
                        events.extend(self.minimum());
                    }
                }
                if self.active == 0 {
                    events.push(WatermarkEvent::Status(status));
                }
            }
        }
        Ok(events)
    }
    pub fn end_channel(&mut self, channel: InputChannelInfo) -> Result<Vec<WatermarkEvent>> {
        let (mark, status) = self.channels.remove(&channel).ok_or_else(unknown_channel)?;
        self.aligned.remove(&(mark, channel));
        if status == WatermarkStatus::Active {
            self.active -= 1;
        }
        let mut events: Vec<_> = self.minimum().into_iter().collect();
        if !self.channels.is_empty() && self.active == 0 && status == WatermarkStatus::Active {
            events.push(WatermarkEvent::Status(WatermarkStatus::Idle));
        }
        Ok(events)
    }
}
fn unknown_channel() -> RhError {
    RhError::new(ErrorCode::Network, "unknown watermark channel")
}
