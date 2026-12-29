use super::{CdcOffset, CdcPhase, CdcRecord, CdcSplit, CdcTable, Image, Operation, Plan, Plans};
use crate::{common::invalid, InputStatus, ReaderOutput, SourceReader};
use flink_table_common::RowKind;
use rh_common_error::Result;
use std::collections::{BTreeMap, VecDeque};

pub struct CdcReader {
    table: CdcTable,
    plans: Plans,
    plan: Option<Plan>,
    splits: VecDeque<CdcSplit>,
    buffer: VecDeque<Image>,
    done: bool,
}

impl CdcReader {
    pub(super) fn new(table: CdcTable, plans: Plans) -> Self {
        Self {
            table,
            plans,
            plan: None,
            splits: VecDeque::new(),
            buffer: VecDeque::new(),
            done: false,
        }
    }
}

// Fold the committed changes into the base snapshot before emitting any row.
// A delete removes the key even if the base image was fetched by a prior task.
fn reconcile(images: Vec<Image>) -> VecDeque<Image> {
    let mut rows = BTreeMap::new();
    for mut image in images {
        if image.row.kind == RowKind::Delete {
            rows.remove(&image.key);
        } else {
            image.row.kind = RowKind::Insert;
            rows.insert(image.key.clone(), image);
        }
    }
    rows.into_values().collect()
}

fn emit(
    output: &mut dyn ReaderOutput<CdcRecord>,
    table: &CdcTable,
    image: &Image,
    offset: CdcOffset,
) -> Result<()> {
    output.collect(
        CdcRecord {
            table: table.id().clone(),
            row: image.row.clone(),
            timestamp: image.timestamp,
            offset,
        },
        Some(image.timestamp),
    )
}

impl SourceReader<CdcRecord> for CdcReader {
    type Split = CdcSplit;

    fn add_splits(&mut self, splits: Vec<CdcSplit>) -> Result<()> {
        if self.done {
            return Err(invalid("CDC reader has no more splits"));
        }
        let Some(first) = splits.first() else {
            return Ok(());
        };
        let plan = match &self.plan {
            Some(plan) => plan.clone(),
            None => self.plans.get(first.run)?,
        };
        plan.lock()
            .unwrap()
            .validate_splits(&self.splits, &splits)?;
        self.plan = Some(plan);
        for split in splits {
            // A returned snapshot can be reassigned to the waiting log reader.
            if matches!(split.phase, CdcPhase::Snapshot { .. })
                && self
                    .splits
                    .back()
                    .is_some_and(|s| matches!(s.phase, CdcPhase::Incremental { .. }))
            {
                self.splits.insert(self.splits.len() - 1, split);
            } else {
                self.splits.push_back(split);
            }
        }
        Ok(())
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<CdcRecord>) -> Result<InputStatus> {
        while let Some(split) = self.splits.front_mut() {
            let plan = self.plan.as_ref().unwrap();
            match &mut split.phase {
                CdcPhase::Snapshot {
                    chunk,
                    start,
                    end,
                    low_watermark,
                    high_watermark,
                    last_key,
                } => {
                    if self.buffer.is_empty() {
                        let reply = self.table.request(Operation::Snapshot {
                            start: start.clone(),
                            end: end.clone(),
                            low: low_watermark.position(),
                            high: high_watermark.as_ref().map(CdcOffset::position),
                        })?;
                        *high_watermark = Some(reply.offset(low_watermark));
                        self.buffer = reconcile(reply.images);
                        // Resume strictly after the last collected key of a
                        // partially drained chunk restored from a checkpoint.
                        if let Some(last) = last_key.as_ref() {
                            while self.buffer.front().is_some_and(|image| &image.key <= last) {
                                self.buffer.pop_front();
                            }
                        }
                    }
                    let high = high_watermark.as_ref().unwrap();
                    let emitted = self.buffer.front().is_some();
                    if let Some(image) = self.buffer.front() {
                        emit(output, &self.table, image, high.clone())?;
                        *last_key = Some(image.key.clone());
                        self.buffer.pop_front();
                    }
                    if self.buffer.is_empty() {
                        plan.lock().unwrap().chunks[*chunk].high = Some(high.clone());
                        self.splits.pop_front();
                    }
                    if emitted {
                        return Ok(InputStatus::MoreAvailable);
                    }
                }
                CdcPhase::Incremental { offset, until } => {
                    if self.buffer.is_empty() {
                        if !plan.lock().unwrap().prepare_stream(offset) {
                            return Ok(InputStatus::NothingAvailable);
                        }
                        if *until == Some(offset.position()) {
                            self.splits.pop_front();
                            continue;
                        }
                        let reply = self.table.request(Operation::Read {
                            after: offset.position(),
                            until: *until,
                        })?;
                        let Some(last) = reply.images.last() else {
                            return Ok(InputStatus::NothingAvailable);
                        };
                        let tail = (last.position, last.tx_id);
                        let state = plan.lock().unwrap();
                        self.buffer.extend(
                            reply
                                .images
                                .into_iter()
                                .filter(|image| !state.covers(image)),
                        );
                        if self.buffer.is_empty() {
                            // All images in the batch are reflected in the snapshot.
                            *offset = offset.at(tail.0, tail.1);
                            continue;
                        }
                    }
                    let image = self.buffer.front().unwrap();
                    let next = offset.at(image.position, image.tx_id);
                    emit(output, &self.table, image, next.clone())?;
                    *offset = next;
                    self.buffer.pop_front();
                    return Ok(InputStatus::MoreAvailable);
                }
            }
        }
        Ok(if self.done {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<CdcSplit>> {
        Ok(self.splits.iter().cloned().collect())
    }

    fn close(&mut self) -> Result<()> {
        self.buffer.clear();
        self.splits.clear();
        self.plan = None;
        self.done = true;
        Ok(())
    }
}
