//! Source watermark alignment. Reports and alignment events travel out of band,
//! so a paused reader can still report progress and receive a new limit.
//! Register one participant per subtask and send its `current_report`, or
//! register individual splits and send their `split_report` values directly.
use crate::{PeriodicCallback, TestProcessingTimeService, TimerHandle, WatermarkEvent};
use flink_core::{Watermark, WatermarkStatus};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkAlignmentParams {
    watermark_group: String,
    max_allowed_watermark_drift: Duration,
    update_interval: Duration,
}

impl WatermarkAlignmentParams {
    pub const DEFAULT_UPDATE_INTERVAL: Duration = Duration::from_millis(1000);
    const DISABLED_DRIFT: Duration = Duration::from_millis(i64::MAX as u64);

    pub fn disabled() -> Self {
        Self {
            watermark_group: String::new(),
            max_allowed_watermark_drift: Self::DISABLED_DRIFT,
            update_interval: Duration::ZERO,
        }
    }

    pub fn with_default_interval(group: impl Into<String>, drift: Duration) -> Result<Self> {
        Self::new(group, drift, Self::DEFAULT_UPDATE_INTERVAL)
    }

    pub fn new(
        group: impl Into<String>,
        max_allowed_watermark_drift: Duration,
        update_interval: Duration,
    ) -> Result<Self> {
        let watermark_group = group.into();
        if watermark_group.trim().is_empty() {
            return Err(RhError::new(ErrorCode::Config, "empty watermark group"));
        }
        for (name, duration) in [
            ("watermark drift", max_allowed_watermark_drift),
            ("watermark update interval", update_interval),
        ] {
            if !(1..=i64::MAX as u128).contains(&duration.as_millis()) {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("{name} must fit in a positive number of milliseconds"),
                ));
            }
        }
        Ok(Self {
            watermark_group,
            max_allowed_watermark_drift,
            update_interval,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.max_allowed_watermark_drift < Self::DISABLED_DRIFT
    }

    pub fn watermark_group(&self) -> &str {
        &self.watermark_group
    }

    pub fn max_allowed_watermark_drift(&self) -> Duration {
        self.max_allowed_watermark_drift
    }

    pub fn update_interval(&self) -> Duration {
        self.update_interval
    }

    /// Schedule either the reader's report or the coordinator's announcement.
    /// Both use one full interval as the initial delay.
    pub fn schedule_updates(
        &self,
        clock: &mut TestProcessingTimeService,
        callback: PeriodicCallback,
    ) -> Result<Option<TimerHandle>> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let interval = self.update_interval.as_millis() as i64;
        clock
            .schedule_with_fixed_delay(interval, interval, callback)
            .map(Some)
    }

    fn limit(&self, minimum: Option<Watermark>) -> Watermark {
        let drift = self.max_allowed_watermark_drift.as_millis() as i64;
        match minimum {
            Some(mark) if self.is_enabled() => Watermark(mark.0.saturating_add(drift)),
            _ => Watermark::MAX_WATERMARK,
        }
    }

    fn event(&self, minimum: Option<Watermark>) -> WatermarkAlignmentEvent {
        WatermarkAlignmentEvent {
            watermark_group: self.watermark_group.clone(),
            max_watermark: self.limit(minimum),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkAlignmentEvent {
    pub watermark_group: String,
    pub max_watermark: Watermark,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatermarkReport {
    pub watermark: Watermark,
    pub status: WatermarkStatus,
}

impl WatermarkReport {
    const INITIAL: Self = Self {
        watermark: Watermark::UNINITIALIZED,
        status: WatermarkStatus::Active,
    };

    fn active_watermark(self) -> Option<Watermark> {
        (self.status == WatermarkStatus::Active).then_some(self.watermark)
    }

    fn exceeds(self, limit: Watermark) -> bool {
        self.status == WatermarkStatus::Active && self.watermark > limit
    }
}

/// Count equal timestamps separately so advancing one of several minima
/// cannot prematurely release the others. Updates cost O(log n).
#[derive(Default)]
struct WatermarkAggregator(BTreeMap<Watermark, usize>);

impl WatermarkAggregator {
    fn replace(&mut self, old: Option<Watermark>, new: Option<Watermark>) {
        if old == new {
            return;
        }
        if let Some(mark) = old {
            let count = self.0.get_mut(&mark).expect("missing active watermark");
            *count -= 1;
            if *count == 0 {
                self.0.remove(&mark);
            }
        }
        if let Some(mark) = new {
            *self.0.entry(mark).or_default() += 1;
        }
    }

    fn minimum(&self) -> Option<Watermark> {
        self.0.first_key_value().map(|(&mark, _)| mark)
    }
}

#[derive(Default)]
struct AlignmentGroup {
    // None means registered but still awaiting the first report of this attempt.
    participants: BTreeMap<String, Option<WatermarkReport>>,
    reported: usize,
    active: WatermarkAggregator,
}

enum ParticipantUpdate {
    Report(WatermarkReport),
    Reset,
    Unregister,
}

/// A participant ID identifies a source subtask or split within its group.
/// Qualify IDs with the source name when multiple sources share a group.
/// The group shares a minimum, while each source supplies its own drift.
#[derive(Default)]
pub struct WatermarkAlignmentCoordinator {
    groups: BTreeMap<String, AlignmentGroup>,
}

impl WatermarkAlignmentCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, params: &WatermarkAlignmentParams, id: impl Into<String>) {
        if params.is_enabled() {
            self.groups
                .entry(params.watermark_group.clone())
                .or_default()
                .participants
                .entry(id.into())
                .or_default();
        }
    }

    pub fn min_active_watermark(&self, group: &str) -> Option<Watermark> {
        self.groups.get(group)?.active.minimum()
    }

    pub fn max_allowed_watermark(&self, params: &WatermarkAlignmentParams) -> Watermark {
        params.limit(self.min_active_watermark(params.watermark_group()))
    }

    /// Periodic announcements skip groups without any reports. If every
    /// reporter is idle, an unbounded limit releases previously paused readers.
    pub fn alignment_event(
        &self,
        params: &WatermarkAlignmentParams,
    ) -> Option<WatermarkAlignmentEvent> {
        let group = self.groups.get(params.watermark_group())?;
        (params.is_enabled() && group.reported != 0).then(|| params.event(group.active.minimum()))
    }

    /// As in SourceCoordinator, the latest snapshot replaces the previous one.
    /// A returning source can lower the group minimum. Duplicate reports are silent.
    pub fn report_watermark(
        &mut self,
        params: &WatermarkAlignmentParams,
        id: &str,
        report: WatermarkReport,
    ) -> Result<Option<WatermarkAlignmentEvent>> {
        self.update(params, id, ParticipantUpdate::Report(report))
    }

    /// Forget the failed attempt's contribution but retain the registration.
    pub fn reset_participant(
        &mut self,
        params: &WatermarkAlignmentParams,
        id: &str,
    ) -> Result<Option<WatermarkAlignmentEvent>> {
        self.update(params, id, ParticipantUpdate::Reset)
    }

    pub fn unregister(
        &mut self,
        params: &WatermarkAlignmentParams,
        id: &str,
    ) -> Result<Option<WatermarkAlignmentEvent>> {
        self.update(params, id, ParticipantUpdate::Unregister)
    }

    fn update(
        &mut self,
        params: &WatermarkAlignmentParams,
        id: &str,
        update: ParticipantUpdate,
    ) -> Result<Option<WatermarkAlignmentEvent>> {
        if !params.is_enabled() {
            return Ok(None);
        }
        let name = params.watermark_group();
        let unknown = || {
            RhError::new(
                ErrorCode::State,
                format!("unknown participant {id} in {name}"),
            )
        };
        let group = self.groups.get_mut(name).ok_or_else(unknown)?;
        let entry = group.participants.get_mut(id).ok_or_else(unknown)?;
        let (previous, current) = match update {
            ParticipantUpdate::Report(report) => (entry.replace(report), Some(report)),
            ParticipantUpdate::Reset => (entry.take(), None),
            ParticipantUpdate::Unregister => {
                let previous = *entry;
                group.participants.remove(id);
                (previous, None)
            }
        };
        if group.participants.is_empty() {
            self.groups.remove(name);
            return Ok(None);
        }
        if previous == current {
            return Ok(None);
        }
        let first_report = previous.is_none();
        if first_report {
            group.reported += 1;
        } else if current.is_none() {
            group.reported -= 1;
        }
        let old_min = group.active.minimum();
        group.active.replace(
            previous.and_then(WatermarkReport::active_watermark),
            current.and_then(WatermarkReport::active_watermark),
        );
        let minimum = group.active.minimum();
        Ok((first_report || minimum != old_min).then(|| params.event(minimum)))
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SplitPauseResumeDiff {
    pub splits_to_pause: Vec<String>,
    pub splits_to_resume: Vec<String>,
}

impl SplitPauseResumeDiff {
    pub fn is_empty(&self) -> bool {
        self.splits_to_pause.is_empty() && self.splits_to_resume.is_empty()
    }

    fn reconcile(&mut self, paused: &mut BTreeSet<String>, id: &str, should_pause: bool) {
        if should_pause {
            if !paused.contains(id) {
                paused.insert(id.to_owned());
                self.splits_to_pause.push(id.to_owned());
            }
        } else if let Some(id) = paused.take(id) {
            self.splits_to_resume.push(id);
        }
    }
}

/// SourceOperator's per-split alignment. Apply the returned changes to the
/// reader or check `can_consume` before polling each split.
pub struct WatermarkAlignmentController {
    params: WatermarkAlignmentParams,
    splits: BTreeMap<String, WatermarkReport>,
    active: WatermarkAggregator,
    latest_watermark: Watermark,
    max_allowed_watermark: Watermark,
    paused_splits: BTreeSet<String>,
}

impl WatermarkAlignmentController {
    pub fn new(params: WatermarkAlignmentParams) -> Self {
        Self {
            params,
            splits: BTreeMap::new(),
            active: WatermarkAggregator::default(),
            latest_watermark: Watermark::UNINITIALIZED,
            max_allowed_watermark: Watermark::MAX_WATERMARK,
            paused_splits: BTreeSet::new(),
        }
    }

    pub fn register_split(&mut self, id: impl Into<String>) {
        self.splits.entry(id.into()).or_insert_with(|| {
            self.active.replace(None, Some(Watermark::UNINITIALIZED));
            WatermarkReport::INITIAL
        });
    }

    pub fn unregister_split(&mut self, id: &str) -> Result<()> {
        let split = self.splits.remove(id).ok_or_else(unknown_split)?;
        self.paused_splits.remove(id);
        self.update_minimum(split.active_watermark(), None);
        Ok(())
    }

    pub fn reset_split(&mut self, id: &str) -> Result<SplitPauseResumeDiff> {
        self.update_split(id, |split| *split = WatermarkReport::INITIAL)
    }

    pub fn split_report(&self, id: &str) -> Result<WatermarkReport> {
        self.splits.get(id).copied().ok_or_else(unknown_split)
    }

    /// Like SourceOperator, skip uninitialized reports and send MAX while idle.
    /// Preserve the real watermark so reactivation can report it again.
    pub fn current_report(&self) -> Option<WatermarkReport> {
        if !self.params.is_enabled() || self.latest_watermark == Watermark::UNINITIALIZED {
            return None;
        }
        Some(if self.active.minimum().is_some() {
            WatermarkReport {
                watermark: self.latest_watermark,
                status: WatermarkStatus::Active,
            }
        } else {
            WatermarkReport {
                watermark: Watermark::MAX_WATERMARK,
                status: WatermarkStatus::Idle,
            }
        })
    }

    pub fn max_allowed_watermark(&self) -> Watermark {
        self.max_allowed_watermark
    }

    pub fn paused_splits(&self) -> &BTreeSet<String> {
        &self.paused_splits
    }

    /// Whole-reader gate for sources that poll a single combined output.
    pub fn should_wait_for_alignment(&self) -> bool {
        self.latest_watermark > self.max_allowed_watermark
    }

    /// An idle split must remain pollable so it can become active again.
    pub fn can_consume(&self, id: &str) -> bool {
        self.splits.contains_key(id) && !self.paused_splits.contains(id)
    }

    pub fn on_split_event(
        &mut self,
        id: &str,
        event: WatermarkEvent,
    ) -> Result<SplitPauseResumeDiff> {
        self.update_split(id, |split| match event {
            WatermarkEvent::Watermark(mark) => {
                split.watermark = split.watermark.max(mark);
                split.status = WatermarkStatus::Active;
            }
            WatermarkEvent::Status(status) => split.status = status,
        })
    }

    fn update_split(
        &mut self,
        id: &str,
        update: impl FnOnce(&mut WatermarkReport),
    ) -> Result<SplitPauseResumeDiff> {
        let split = self.splits.get_mut(id).ok_or_else(unknown_split)?;
        let previous = *split;
        update(split);
        let mut diff = SplitPauseResumeDiff::default();
        if *split == previous {
            return Ok(diff);
        }
        diff.reconcile(
            &mut self.paused_splits,
            id,
            split.exceeds(self.max_allowed_watermark),
        );
        let current = split.active_watermark();
        self.update_minimum(previous.active_watermark(), current);
        Ok(diff)
    }

    fn update_minimum(&mut self, old: Option<Watermark>, new: Option<Watermark>) {
        self.active.replace(old, new);
        if let Some(minimum) = self.active.minimum() {
            self.latest_watermark = self.latest_watermark.max(minimum);
        }
    }

    pub fn handle_event(&mut self, event: &WatermarkAlignmentEvent) -> SplitPauseResumeDiff {
        let mut diff = SplitPauseResumeDiff::default();
        if !self.params.is_enabled()
            || event.watermark_group != self.params.watermark_group
            || event.max_watermark == self.max_allowed_watermark
        {
            return diff;
        }
        self.max_allowed_watermark = event.max_watermark;
        for (id, split) in &self.splits {
            diff.reconcile(
                &mut self.paused_splits,
                id,
                split.exceeds(self.max_allowed_watermark),
            );
        }
        diff
    }
}

fn unknown_split() -> RhError {
    RhError::new(ErrorCode::State, "unknown watermark alignment split")
}
