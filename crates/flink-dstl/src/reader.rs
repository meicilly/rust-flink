use crate::{
    format::{crc32, header, FIXED_BODY, HEADER_SIZE},
    invalid, SegmentMeta, SequenceNumber, StateChange, StateChangelogHandle,
};
use flink_core::KeyGroupRange;
use rh_common_error::Result;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::Path,
};

#[derive(Debug, Default, Clone, Copy)]
pub struct FsStateChangelogReader;

type Record = (SequenceNumber, StateChange);

struct ReadResult {
    records: Vec<Record>,
    last_extent: Option<(u64, SequenceNumber)>,
}

impl FsStateChangelogReader {
    pub fn read(&self, handle: &StateChangelogHandle) -> Result<Vec<Record>> {
        self.read_range(handle, handle.from_sqn, handle.to_sqn)
    }

    /// Use for a published prefix followed by another handle. Even its final
    /// frame is interior to the combined log and must be intact.
    pub fn read_strict(&self, handle: &StateChangelogHandle) -> Result<Vec<Record>> {
        Ok(self
            .read_interval(handle, handle.from_sqn, handle.to_sqn, false)?
            .records)
    }

    /// Repair a terminal handle and update its index for subsequent checkpoints.
    /// The new boundary is the end of the physical log, even if the last frames
    /// belong to key groups filtered out of the returned records.
    pub fn read_recovered(&self, handle: &mut StateChangelogHandle) -> Result<Vec<Record>> {
        let read = self.read_interval(handle, handle.from_sqn, handle.to_sqn, true)?;
        if let (Some((length, end)), Some(last)) = (read.last_extent, handle.segments.last_mut()) {
            handle.to_sqn = end.max(handle.from_sqn);
            if end <= last.from_sqn || end <= handle.from_sqn {
                handle.segments.pop();
            } else {
                last.to_sqn = end;
                last.length = length;
            }
        }
        handle.persisted_size = 0;
        Ok(read.records)
    }

    /// Validate complete physical segments before applying either filter.
    /// Only the final segment of the entire log can have a torn tail.
    pub fn read_range(
        &self,
        handle: &StateChangelogHandle,
        from: SequenceNumber,
        to: SequenceNumber,
    ) -> Result<Vec<Record>> {
        Ok(self.read_interval(handle, from, to, true)?.records)
    }

    fn read_interval(
        &self,
        handle: &StateChangelogHandle,
        from: SequenceNumber,
        to: SequenceNumber,
        repair: bool,
    ) -> Result<ReadResult> {
        if from < handle.from_sqn
            || from > to
            || to > handle.to_sqn
            || handle.key_group_range.is_empty()
        {
            return Err(invalid("invalid DSTL read range"));
        }
        let mut next = handle.from_sqn;
        for (i, meta) in handle.segments.iter().enumerate() {
            if meta.from_sqn > next
                || (i > 0 && meta.from_sqn != next)
                || meta.to_sqn <= next
                || meta.length < HEADER_SIZE as u64
                || meta.key_group_range.intersection(handle.key_group_range)
                    != handle.key_group_range
            {
                return Err(invalid("invalid or discontinuous DSTL segment index"));
            }
            next = meta.to_sqn;
        }
        if next != handle.to_sqn {
            return Err(invalid("incomplete DSTL segment index"));
        }

        let mut records = Vec::new();
        let mut last_extent = None;
        for meta in &handle.segments {
            let extent = read_segment(meta, repair && meta.to_sqn == handle.to_sqn, |frame| {
                if frame.sqn >= from
                    && frame.sqn < to
                    && handle.key_group_range.contains(frame.group)
                {
                    records.push((
                        frame.sqn,
                        StateChange::new(frame.group, frame.operation, frame.payload),
                    ));
                }
            })?;
            last_extent = Some(extent);
        }
        Ok(ReadResult {
            records,
            last_extent,
        })
    }

    /// Rebuild an unpublished last segment after a crash. The caller must have
    /// exclusive ownership of this standalone file (no active writer).
    pub fn recover_segment(&self, path: impl AsRef<Path>) -> Result<StateChangelogHandle> {
        let path = fs::canonicalize(path)?;
        let data = fs::read(&path)?;
        let head = data
            .first_chunk::<HEADER_SIZE>()
            .ok_or_else(|| invalid("short DSTL header"))?;
        let from_sqn = SequenceNumber(u64::from_be_bytes(head[8..16].try_into().unwrap()));
        let key_group_range = KeyGroupRange::new(
            i32::from_be_bytes(head[16..20].try_into().unwrap()),
            i32::from_be_bytes(head[20..24].try_into().unwrap()),
        )
        .map_err(|_| invalid("invalid DSTL header key groups"))?;
        let mut meta = SegmentMeta {
            path,
            offset: 0,
            length: data.len() as u64,
            from_sqn,
            to_sqn: from_sqn,
            key_group_range,
        };
        let (valid, to_sqn) = scan(&data, &meta, true, false, |_| {})?;
        if valid < meta.length {
            repair_tail(&meta, meta.length, valid)?;
        }
        meta.to_sqn = to_sqn;
        meta.length = valid;
        Ok(StateChangelogHandle {
            segments: if from_sqn == to_sqn {
                vec![]
            } else {
                vec![meta]
            },
            key_group_range,
            from_sqn,
            to_sqn,
            persisted_size: 0,
        })
    }
}

fn read_segment(
    meta: &SegmentMeta,
    last: bool,
    emit: impl FnMut(Frame<'_>),
) -> Result<(u64, SequenceNumber)> {
    let end = meta
        .offset
        .checked_add(meta.length)
        .ok_or_else(|| invalid("DSTL extent overflow"))?;
    let mut file = File::open(&meta.path)?;
    let size = file.metadata()?.len();
    file.seek(SeekFrom::Start(meta.offset))?;
    let mut data = Vec::new();
    (&mut file).take(meta.length).read_to_end(&mut data)?;
    let trailing_cut = if last && meta.offset == 0 && size > end {
        let mut extra = Vec::new();
        file.read_to_end(&mut extra)?;
        torn_append(&extra, meta)
    } else {
        None
    };
    // A torn append may follow a damaged final CRC. If any complete frames
    // follow the published extent then the published tail is interior.
    let allow_tail = last && (size <= end || trailing_cut == Some(0));
    let (valid, next) = scan(&data, meta, allow_tail, true, emit)?;
    if allow_tail && meta.offset + valid < size {
        repair_tail(meta, size, valid)?;
    } else if let Some(keep) = trailing_cut {
        repair_tail(meta, size, meta.length + keep)?;
    }
    Ok((valid, next))
}

// Validate later frames only to locate an incomplete append. They are outside
// the checkpoint and must neither be emitted nor discarded during its replay.
fn torn_append(extra: &[u8], meta: &SegmentMeta) -> Option<u64> {
    let mut pos = 0;
    let mut next = meta.to_sqn;
    while pos < extra.len() {
        let tail = &extra[pos..];
        let Ok(frame) = decode_frame(tail) else {
            // A packed neighbor or a surviving subsequent frame rules out a
            // single torn tail. Leave the bytes for their respective owners.
            return (!tail.windows(4).any(|w| w == b"DSTL") && !has_frame_from(tail, next))
                .then_some(pos as u64);
        };
        if frame.sqn != next || !meta.key_group_range.contains(frame.group) {
            return None;
        }
        next = next.checked_next()?;
        pos += frame.len;
    }
    None
}

fn scan(
    data: &[u8],
    meta: &SegmentMeta,
    allow_tail: bool,
    sealed: bool,
    mut emit: impl FnMut(Frame<'_>),
) -> Result<(u64, SequenceNumber)> {
    if !data.starts_with(&header(meta.from_sqn, meta.key_group_range)) {
        return Err(invalid(
            "corrupt DSTL segment header (magic, version, range or CRC32)",
        ));
    }
    let mut pos = HEADER_SIZE;
    let mut sqn = meta.from_sqn;
    while pos < data.len() {
        if sealed && sqn >= meta.to_sqn {
            return Err(invalid("unexpected data after DSTL sequence interval"));
        }
        let remaining = &data[pos..];
        let following = sqn
            .checked_next()
            .ok_or_else(|| invalid("DSTL sequence overflow"))?;
        let frame = match decode_frame(remaining) {
            Ok(frame) => frame,
            Err(error) => {
                // A damaged length can swallow later records. Check the sealed
                // index, and for an unsealed or shortened file look for a
                // checksum-valid successor before permitting any truncation.
                let interior =
                    sealed && following != meta.to_sqn && data.len() as u64 == meta.length;
                if !allow_tail || interior || has_frame_from(remaining, following) {
                    return Err(error);
                }
                return Ok((pos as u64, sqn));
            }
        };
        if frame.sqn != sqn || !meta.key_group_range.contains(frame.group) {
            return Err(invalid("incorrect DSTL sequence or key group"));
        }
        pos += frame.len;
        emit(frame);
        sqn = following;
    }
    // A short file ending exactly at a frame boundary needs no repair.
    let short_tail = allow_tail && (pos as u64) < meta.length && sqn < meta.to_sqn;
    if sealed && !short_tail && (sqn != meta.to_sqn || pos as u64 != meta.length) {
        return Err(invalid("missing DSTL frames"));
    }
    Ok((pos as u64, sqn))
}

fn repair_tail(meta: &SegmentMeta, observed: u64, valid: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(&meta.path)?;
    let current = file.metadata()?.len();
    if current == meta.offset + valid {
        // Another restoring subtask already repaired the same shared file.
        return Ok(());
    }
    if current != observed {
        return Err(invalid("DSTL segment changed during recovery"));
    }
    file.set_len(meta.offset + valid)?;
    file.sync_all()?;
    Ok(())
}

fn has_frame_from(data: &[u8], next: SequenceNumber) -> bool {
    // Even if more than one frame was damaged, never cut off a checksum-valid
    // successor. Bound candidate sequences by the minimum physical frame size.
    let max = next
        .0
        .saturating_add((data.len() / (FIXED_BODY + 8)) as u64);
    data.windows(FIXED_BODY + 8)
        .enumerate()
        .skip(1)
        .any(|(pos, prefix)| {
            let sequence = u64::from_be_bytes(prefix[4..12].try_into().unwrap());
            (next.0..=max).contains(&sequence) && decode_frame(&data[pos..]).is_ok()
        })
}

fn frame_len(data: &[u8]) -> Option<usize> {
    (u32::from_be_bytes(*data.first_chunk::<4>()?) as usize).checked_add(8)
}

struct Frame<'a> {
    len: usize,
    sqn: SequenceNumber,
    group: i32,
    operation: crate::StateChangeOperation,
    payload: &'a [u8],
}

fn decode_frame(data: &[u8]) -> Result<Frame<'_>> {
    let frame = frame_len(data)
        .filter(|len| *len >= FIXED_BODY + 8)
        .and_then(|len| data.get(..len))
        .ok_or_else(|| invalid("invalid or truncated DSTL frame length"))?;
    let (body, checksum) = frame.split_last_chunk::<4>().unwrap();
    if crc32(body).to_be_bytes() != *checksum {
        return Err(invalid("DSTL frame CRC32 mismatch"));
    }
    Ok(Frame {
        len: frame.len(),
        sqn: SequenceNumber(u64::from_be_bytes(body[4..12].try_into().unwrap())),
        group: i32::from_be_bytes(body[12..16].try_into().unwrap()),
        operation: body[16].try_into()?,
        payload: &body[17..],
    })
}
