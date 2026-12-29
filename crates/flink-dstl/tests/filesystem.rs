use flink_core::{KeyGroupRange, OperatorID};
use flink_dstl::{
    FsStateChangelogReader, FsStateChangelogStorage, FsStateChangelogWriter, SequenceNumber as Sqn,
    StateChange, StateChangeOperation as Op, StateChangelogHandle, StateChangelogWriter,
};
use flink_state::KeyedStateHandle;
use rh_common_error::Result;
use std::{fs, io::Write, path::PathBuf};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", OperatorID::new())))
    }

    fn writer(&self) -> Result<FsStateChangelogWriter> {
        FsStateChangelogStorage::new(&self.0)?.create_writer(KeyGroupRange::new(0, 3)?)
    }

    fn segment(&self) -> Result<StateChangelogHandle> {
        let mut w = self.writer()?;
        for i in 0..3 {
            assert_eq!(w.append(change(i))?, Sqn(i as u64));
        }
        w.persist(Sqn(0))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn change(group: i32) -> StateChange {
    StateChange::new(group, Op::Set, [group as u8, 0, 255])
}

#[test]
fn persisted_segments_are_immutable_and_reusable() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    assert_eq!(writer.initial_sequence_number(), Sqn(0));
    assert!(writer.persist(Sqn(0))?.segments.is_empty());
    assert!(writer.append(change(4)).is_err());
    writer.append(change(0))?;
    let first = writer.persist(Sqn(0))?;
    writer.confirm(Sqn(0), Sqn(1))?;
    writer.append(change(2))?;
    writer.append(StateChange::new(0, Op::Clear, []))?;
    let all = writer.persist(Sqn(0))?;
    assert_eq!(first.segments[0], all.segments[0]);
    assert_eq!(all.checkpointed_size(), all.segments[1].length);
    assert_eq!(
        all.state_size(),
        first.state_size() + all.checkpointed_size()
    );
    drop(writer);
    assert_eq!(FsStateChangelogReader.read(&first)?, [(Sqn(0), change(0))]);
    assert_eq!(
        FsStateChangelogReader.read(&all)?,
        [
            (Sqn(0), change(0)),
            (Sqn(1), change(2)),
            (Sqn(2), StateChange::new(0, Op::Clear, []))
        ]
    );
    Ok(())
}

#[test]
fn intervals_can_slice_a_segment_and_filter_groups() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    for i in 0..4 {
        writer.append(change(i))?;
    }
    let handle = writer.persist(Sqn(1))?;
    let reader = FsStateChangelogReader;
    assert_eq!(
        reader.read_range(&handle, Sqn(2), Sqn(3))?,
        [(Sqn(2), change(2))]
    );
    assert_eq!(
        reader.read(&handle.select(KeyGroupRange::new(0, 1)?).unwrap())?,
        [(Sqn(1), change(1))]
    );
    assert!(reader.read_range(&handle, Sqn(0), Sqn(1)).is_err());
    assert!(reader.read_range(&handle, Sqn(2), Sqn(5)).is_err());
    assert!(reader.read_range(&handle, Sqn(3), Sqn(2)).is_err());
    assert!(writer.persist(Sqn(5)).is_err());
    Ok(())
}

#[test]
fn sealed_extent_at_nonzero_offset_ignores_its_neighbors() -> Result<()> {
    let dir = Directory::new();
    let mut handle = dir.segment()?;
    let segment = &mut handle.segments[0];
    let mut bytes = vec![1; 19];
    segment.offset = bytes.len() as u64;
    bytes.extend(fs::read(&segment.path)?);
    bytes.extend([7; 12]);
    fs::write(&segment.path, &bytes)?;
    assert_eq!(FsStateChangelogReader.read(&handle)?.len(), 3);
    assert_eq!(fs::read(&handle.segments[0].path)?, bytes);
    Ok(())
}

#[test]
fn torn_prefix_payload_and_crc_keep_the_complete_prefix() -> Result<()> {
    let dir = Directory::new();
    let handle = dir.segment()?;
    let segment = &handle.segments[0];
    let bytes = fs::read(&segment.path)?;
    // Every frame here is 4 + 8 + 4 + 1 + 3 + 4 bytes.
    for missing in 1..=24 {
        fs::write(&segment.path, &bytes[..bytes.len() - missing])?;
        let records = FsStateChangelogReader.read(&handle)?;
        assert_eq!(records, [(Sqn(0), change(0)), (Sqn(1), change(1))]);
        assert_eq!(fs::metadata(&segment.path)?.len(), segment.length - 24);
        assert_eq!(FsStateChangelogReader.read(&handle)?, records);
    }
    Ok(())
}

#[test]
fn bad_final_frame_and_partial_append_are_repaired_on_disk() -> Result<()> {
    let dir = Directory::new();
    let handle = dir.segment()?;
    let segment = &handle.segments[0];
    fs::OpenOptions::new()
        .append(true)
        .open(&segment.path)?
        .write_all(&[0, 0, 0, 42, 0])?;
    assert_eq!(FsStateChangelogReader.read(&handle)?.len(), 3);
    assert_eq!(fs::metadata(&segment.path)?.len(), segment.length);
    let mut data = fs::read(&segment.path)?;
    *data.last_mut().unwrap() ^= 1;
    fs::write(&segment.path, &data)?;
    assert_eq!(FsStateChangelogReader.read(&handle)?.len(), 2);
    assert_eq!(fs::metadata(&segment.path)?.len(), segment.length - 24);
    Ok(())
}

#[test]
fn corrupt_headers_and_interior_frames_are_never_repaired() -> Result<()> {
    let dir = Directory::new();
    let handle = dir.segment()?;
    let segment = &handle.segments[0];
    let bytes = fs::read(&segment.path)?;
    for index in [0, 7, 10, 27, 28, 28 + 24, bytes.len() - 25] {
        let mut corrupt = bytes.clone();
        corrupt[index] ^= 128;
        fs::write(&segment.path, &corrupt)?;
        let error = FsStateChangelogReader.read(&handle).unwrap_err();
        if index == bytes.len() - 25 {
            assert!(error.message.contains("CRC32"));
        }
        assert_eq!(fs::read(&segment.path)?, corrupt);
    }
    fs::write(&segment.path, &bytes[..27])?;
    assert!(FsStateChangelogReader.read(&handle).is_err());
    Ok(())
}

#[test]
fn damaged_tail_of_an_earlier_segment_is_an_error() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(1))?;
    let first = writer.persist(Sqn(0))?;
    writer.append(change(2))?;
    let all = writer.persist(Sqn(0))?;
    let path = &first.segments[0].path;
    let mut bytes = fs::read(path)?;
    bytes.pop();
    fs::write(path, &bytes)?;
    assert!(FsStateChangelogReader.read(&all).is_err());
    assert_eq!(fs::read(path)?, bytes);
    Ok(())
}

#[test]
fn abort_retry_and_overlapping_confirmations_preserve_live_segments() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(0))?;
    let handle = writer.persist(Sqn(0))?;
    writer.reset(Sqn(0), Sqn(1))?;
    assert_eq!(writer.persist(Sqn(0))?, handle);
    assert_eq!(writer.persist(Sqn(0))?.checkpointed_size(), 0);
    writer.confirm(Sqn(0), Sqn(1))?;
    writer.reset(Sqn(0), Sqn(1))?;
    assert!(writer.confirm(Sqn(0), Sqn(2)).is_err());
    drop(writer);
    assert_eq!(FsStateChangelogReader.read(&handle)?, [(Sqn(0), change(0))]);
    Ok(())
}

#[test]
fn truncation_reclaims_whole_extents_and_retains_partial_segments() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(0))?;
    writer.append(change(1))?;
    let first = writer.persist(Sqn(0))?;
    let path = &first.segments[0].path;
    writer.confirm(Sqn(0), Sqn(2))?;
    writer.truncate(Sqn(1))?;
    assert!(path.exists());
    assert!(writer.persist(Sqn(0)).is_err());
    writer.append(change(2))?;
    let suffix = writer.persist(Sqn(1))?;
    assert_eq!(
        FsStateChangelogReader.read(&suffix)?,
        [(Sqn(1), change(1)), (Sqn(2), change(2))]
    );
    writer.reset(Sqn(1), Sqn(3))?;
    writer.truncate(Sqn(2))?;
    assert!(!path.exists());
    assert!(suffix.segments[1].path.exists());
    writer.append(change(3))?;
    assert!(writer.truncate(Sqn(5)).is_err());
    writer.truncate(Sqn(4))?;
    assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
    assert_eq!(writer.append(change(0))?, Sqn(4));
    Ok(())
}

#[test]
fn recover_unpublished_segment_without_a_handle_and_reject_interior_length_damage() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    for i in 0..3 {
        writer.append(change(i))?;
    }
    let path = dir.0.join("crashed.dstl");
    fs::copy(&writer.active_segment().unwrap().path, &path)?;
    drop(writer);
    let mut data = fs::read(&path)?;
    data[28 + 24] ^= 128;
    fs::write(&path, &data)?;
    assert!(FsStateChangelogReader.recover_segment(&path).is_err());
    assert_eq!(fs::read(&path)?, data);
    data[28 + 24] ^= 128;
    data.truncate(data.len() - 5);
    fs::write(&path, data)?;
    let handle = FsStateChangelogReader.recover_segment(&path)?;
    assert_eq!(handle.to_sqn, Sqn(2));
    assert_eq!(
        FsStateChangelogReader.read(&handle)?,
        [(Sqn(0), change(0)), (Sqn(1), change(1))]
    );
    assert_eq!(fs::metadata(&path)?.len(), handle.segments[0].length);
    Ok(())
}

#[test]
fn local_uri_and_sequence_exhaustion_are_checked_before_append() -> Result<()> {
    let dir = Directory::new();
    assert!(FsStateChangelogStorage::new("s3://example/log").is_err());
    let storage = FsStateChangelogStorage::new(format!("file://{}", dir.0.display()))?;
    let mut writer = storage.create_writer_from(KeyGroupRange::new(0, 0)?, Sqn(u64::MAX - 1))?;
    assert_eq!(writer.append(change(0))?, Sqn(u64::MAX - 1));
    assert!(writer.append(change(0)).is_err());
    let handle = writer.persist(Sqn(u64::MAX - 1))?;
    assert_eq!(
        FsStateChangelogReader.read(&handle)?,
        [(Sqn(u64::MAX - 1), change(0))]
    );
    Ok(())
}

#[test]
fn gc_counts_files_once_and_respects_pending_and_selected_handles() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(0))?;
    writer.append(change(1))?;
    let first = writer.persist(Sqn(0))?;
    writer.confirm(Sqn(0), Sqn(2))?;
    let selected = first.select(KeyGroupRange::new(1, 1)?).unwrap();
    writer.append(change(2))?;
    let second = writer.persist(Sqn(2))?;
    writer.confirm(Sqn(2), Sqn(3))?;
    writer.append(change(3))?;
    let pending = writer.persist(Sqn(3))?;
    let duplicate = writer.persist(Sqn(3))?;
    writer.reset(Sqn(3), Sqn(4))?;

    let stats = writer.collect_garbage(Sqn(4), &[selected.clone(), first])?;
    assert_eq!(stats.reclaimed_segments, 1);
    assert_eq!(stats.reclaimed_bytes, second.state_size());
    assert_eq!(stats.reclaimed_records, 1);
    assert!(!second.segments[0].path.exists());
    assert_eq!(
        FsStateChangelogReader.read(&selected)?,
        [(Sqn(1), change(1))]
    );
    assert_eq!(
        FsStateChangelogReader.read(&pending)?,
        [(Sqn(3), change(3))]
    );
    assert_eq!(duplicate.checkpointed_size(), 0);
    writer.confirm(Sqn(3), Sqn(4))?;
    let stats = writer.collect_garbage(Sqn(4), std::slice::from_ref(&pending))?;
    assert_eq!(stats.reclaimed_segments, 1);
    assert_eq!(stats.reclaimed_records, 2);
    assert!(!selected.segments[0].path.exists());
    assert!(pending.segments[0].path.exists());
    writer.truncate(Sqn(4))?;
    assert!(!pending.segments[0].path.exists());
    assert_eq!(writer.collect_garbage(Sqn(4), &[])?, Default::default());
    assert_eq!(writer.gc_stats().reclaimed_segments, 3);
    assert_eq!(writer.gc_stats().reclaimed_records, 4);
    assert_eq!(
        writer.gc_stats().reclaimed_bytes,
        selected.state_size() + second.state_size() + pending.state_size()
    );
    assert_eq!(writer.append(change(0))?, Sqn(4));
    Ok(())
}

#[test]
fn gc_does_not_charge_missing_files_or_remove_another_writers_log() -> Result<()> {
    let dir = Directory::new();
    let other = dir.segment()?;
    let mut writer = dir.writer()?;
    writer.append(change(1))?;
    let missing = writer.persist(Sqn(0))?;
    writer.confirm(Sqn(0), Sqn(1))?;
    fs::remove_file(&missing.segments[0].path)?;
    writer.truncate(Sqn(1))?;
    assert_eq!(writer.gc_stats(), Default::default());
    assert_eq!(FsStateChangelogReader.read_strict(&other)?.len(), 3);
    Ok(())
}

#[test]
fn reopen_sweeps_only_temporary_files_in_the_log_directory() -> Result<()> {
    let dir = Directory::new();
    let handle = dir.segment()?;
    let root = &dir.0;
    fs::write(root.join("empty.tmp"), [])?;
    fs::write(root.join("partial.dstl.tmp"), b"DSTL")?;
    fs::create_dir(root.join("other.tmp"))?;
    fs::write(root.join("other.tmp/nested.tmp"), b"keep")?;
    fs::write(root.join("unrelated"), [])?;
    let storage = FsStateChangelogStorage::new(root)?;
    assert!(!root.join("empty.tmp").exists());
    assert!(!root.join("partial.dstl.tmp").exists());
    assert!(root.join("unrelated").exists());
    assert!(root.join("other.tmp/nested.tmp").exists());
    assert_eq!(storage.cleanup_temp_files()?, 0);
    assert_eq!(storage.create_reader().read_strict(&handle)?.len(), 3);
    Ok(())
}

#[test]
fn recovery_reindexes_the_physical_prefix_before_key_group_filtering() -> Result<()> {
    let dir = Directory::new();
    let mut handle = dir.segment()?.select(KeyGroupRange::new(0, 0)?).unwrap();
    let path = handle.segments[0].path.clone();
    let mut bytes = fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    bytes.extend([0, 0, 0, 21, 0]);
    fs::write(&path, bytes)?;
    let reader = FsStateChangelogReader;
    let records = reader.read_recovered(&mut handle)?;
    assert_eq!(records, [(Sqn(0), change(0))]);
    assert_eq!(handle.to_sqn, Sqn(2));
    assert_eq!(handle.segments[0].to_sqn, Sqn(2));
    assert_eq!(handle.segments[0].length, fs::metadata(path)?.len());
    assert_eq!(reader.read_strict(&handle)?, records);
    Ok(())
}

#[test]
fn recovery_drops_a_fully_torn_last_extent_and_preserves_earlier_segments() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(1))?;
    let first = writer.persist(Sqn(0))?;
    writer.append(change(2))?;
    let mut handle = writer.persist(Sqn(0))?;
    drop(writer);
    let path = &handle.segments[1].path;
    fs::OpenOptions::new().write(true).open(path)?.set_len(29)?;
    let reader = FsStateChangelogReader;
    assert_eq!(reader.read_recovered(&mut handle)?, [(Sqn(0), change(1))]);
    assert_eq!(handle.segments, first.segments);
    assert_eq!(handle.to_sqn, Sqn(1));
    assert_eq!(reader.read_strict(&handle)?, reader.read_strict(&first)?);
    Ok(())
}

#[test]
fn a_torn_append_beyond_the_checkpoint_keeps_all_complete_unpublished_frames() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    writer.append(change(0))?;
    let first = writer.persist(Sqn(0))?;
    writer.append(change(1))?;
    writer.append(change(2))?;
    let rest = writer.persist(Sqn(1))?;
    let bytes = fs::read(&rest.segments[0].path)?;
    let path = &first.segments[0].path;
    fs::OpenOptions::new()
        .append(true)
        .open(path)?
        .write_all(&bytes[28..bytes.len() - 2])?;
    drop(writer);

    let reader = FsStateChangelogReader;
    assert_eq!(reader.read(&first)?, [(Sqn(0), change(0))]);
    assert_eq!(fs::metadata(path)?.len(), first.state_size() + 24);
    let recovered = reader.recover_segment(path)?;
    assert_eq!(
        reader.read_strict(&recovered)?,
        [(Sqn(0), change(0)), (Sqn(1), change(1))]
    );
    Ok(())
}

#[test]
fn multiple_bad_frames_before_a_valid_record_are_not_a_torn_tail() -> Result<()> {
    let dir = Directory::new();
    let handle = dir.segment()?;
    let path = &handle.segments[0].path;
    let mut data = fs::read(path)?;
    data[28 + 23] ^= 1;
    data[28 + 47] ^= 1;
    fs::write(path, &data)?;
    assert!(FsStateChangelogReader.recover_segment(path).is_err());
    assert_eq!(fs::read(path)?, data);
    Ok(())
}

#[test]
fn gc_retry_after_partial_removal_counts_each_segment_once() -> Result<()> {
    let dir = Directory::new();
    let mut writer = dir.writer()?;
    for i in 0..2 {
        writer.append(change(i))?;
        writer.persist(Sqn(i as u64))?;
        writer.confirm(Sqn(i as u64), Sqn(i as u64 + 1))?;
    }
    let all = writer.persist(Sqn(0))?;
    writer.reset(Sqn(0), Sqn(2))?;
    let path = &all.segments[1].path;
    let backup = dir.0.join("saved");
    fs::rename(path, &backup)?;
    fs::create_dir(path)?;
    assert!(writer.truncate(Sqn(2)).is_err());
    assert!(!all.segments[0].path.exists());
    assert_eq!(writer.gc_stats().reclaimed_segments, 1);
    fs::remove_dir(path)?;
    fs::rename(backup, path)?;
    writer.truncate(Sqn(2))?;
    assert_eq!(writer.gc_stats().reclaimed_segments, 2);
    assert_eq!(writer.gc_stats().reclaimed_bytes, all.state_size());
    assert!(!path.exists());
    Ok(())
}
