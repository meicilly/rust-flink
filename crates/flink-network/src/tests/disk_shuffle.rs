use super::*;
use crate::codec::owned_buffer;
use flink_core::DataType;
use std::fs;
use std::path::PathBuf;
use std::thread;

mod hybrid;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("flink-shuffle-{}", JobID::new()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn files(&self, extension: &str) -> Vec<PathBuf> {
        fs::read_dir(&self.0)
            .unwrap()
            .map(|file| file.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == extension))
            .collect()
    }

    fn assert_empty(&self) {
        assert_eq!(fs::read_dir(&self.0).unwrap().count(), 0);
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn record(target: u32, index: u32) -> Bytes {
    let mut bytes = vec![index as u8; 192];
    bytes[..4].copy_from_slice(&target.to_be_bytes());
    bytes[4..8].copy_from_slice(&index.to_be_bytes());
    bytes.into()
}

fn check_record(item: BufferAndBacklog, target: u32, index: u32, sequence: u32) {
    assert_eq!(item.sequence_number, sequence as i32);
    let expected = record(target, index);
    let buffer = item.buffer;
    assert!(!buffer.compressed);
    assert_eq!(buffer.data_type, DataType::DataBuffer);
    assert_eq!(
        &buffer.as_slice()[..4],
        &(expected.len() as i32).to_be_bytes()
    );
    assert_eq!(&buffer.as_slice()[4..], expected.as_ref());
}

fn check_event(item: BufferAndBacklog, event: NetworkEvent, priority: bool, sequence: u32) {
    assert_eq!(item.sequence_number, sequence as i32);
    assert!(!item.buffer.compressed);
    assert_eq!(
        item.buffer.data_type,
        EventSerializer::data_type(&event, priority)
    );
    assert_eq!(EventSerializer::from_buffer(&item.buffer).unwrap(), event);
    if event == NetworkEvent::EndOfPartition {
        assert_eq!(item.backlog, 0);
        assert_eq!(item.next_data_type, None);
    }
}

#[test]
fn bounded_data_independent_cursors_and_checked_random_access() -> Result<()> {
    for codec in [
        CompressionCodec::None,
        CompressionCodec::Lz4,
        CompressionCodec::Zstd,
    ] {
        let dir = TempDir::new();
        let base = dir.0.join("subpartition.7");
        let mut data =
            FileChannelBoundedData::create_with_compression(&base, CompressionConfig::new(codec))?;
        assert!(FileChannelBoundedData::create(&base).is_err());
        assert!(data.create_reader().is_err());
        let first = owned_buffer(vec![5; 5000], DataType::DataBufferWithClearEnd).slice(2..4002)?;
        data.write_buffer(first.clone())?;
        let event = NetworkEvent::Barrier(barrier(8));
        data.write_buffer(EventSerializer::to_buffer(&event, false))?;
        data.write_buffer(owned_buffer(vec![1, 3, 5], DataType::DataBuffer))?;
        assert!(FileChannelBoundedData::open_existing(&base).is_err());
        data.finish()?;
        data.finish()?;
        assert_eq!(data.len(), 3);
        assert!(data.write_buffer(first.clone()).is_err());
        let mut a = data.create_reader()?;
        let mut b = data.create_reader()?;
        let entry = a.entry(0)?;
        assert_eq!(entry.sequence_number, 0);
        assert_eq!(entry.offset, 0);
        assert_eq!(entry.data_type, first.data_type);
        assert_eq!(entry.uncompressed_length, 4000);
        assert_eq!(entry.compressed, codec != CompressionCodec::None);
        assert_eq!(entry.length < 4000, entry.compressed);
        let second = b.entry(1)?;
        assert_eq!(second.offset, entry.length as u64);
        assert!(!second.compressed);
        assert_eq!(second.data_type, DataType::AlignedCheckpointBarrier);
        assert_eq!(a.read_buffer(2)?.as_slice(), [1, 3, 5]);
        assert!(a.read_buffer(usize::MAX).is_err());
        assert_eq!(a.position(), 0);
        assert_eq!(a.backlog(), 2);
        assert_eq!(a.next_buffer()?.unwrap().as_slice(), first.as_slice());
        assert_eq!(a.backlog(), 1);
        assert_eq!(b.position(), 0);
        assert_eq!(
            EventSerializer::from_buffer(&a.next_buffer()?.unwrap())?,
            event
        );
        assert_eq!(a.backlog(), 1);
        assert_eq!(a.next_buffer()?.unwrap().as_slice(), [1, 3, 5]);
        assert!(a.next_buffer()?.is_none());
        assert_eq!(b.next_buffer()?.unwrap().data_type, first.data_type);
        drop((data, a, b));
        let mut reopened = FileChannelBoundedData::open_existing(&base)?;
        let mut reader = reopened.create_reader()?;
        assert_eq!(reader.entry(0)?, entry);
        assert_eq!(reader.read_buffer(0)?.as_slice(), first.as_slice());
        reopened.release()?;
        reopened.release()?;
        assert!(reader.next_buffer().is_err());
        dir.assert_empty();
    }
    Ok(())
}

#[test]
fn corrupt_payload_index_and_incomplete_commits_are_rejected() -> Result<()> {
    let dir = TempDir::new();
    let base = dir.0.join("data");
    let mut data = FileChannelBoundedData::create(&base)?;
    data.write_buffer(owned_buffer(vec![19; 120], DataType::DataBuffer))?;
    data.write_buffer(EventSerializer::to_buffer(
        &NetworkEvent::EndOfPartition,
        false,
    ))?;
    data.finish()?;
    let original = fs::read(data.data_path())?;
    let mut corrupt = original.clone();
    corrupt[4] ^= 1;
    fs::write(data.data_path(), &corrupt)?;
    let mut reader = FileChannelBoundedData::open_existing(&base)?.create_reader()?;
    assert!(reader.next_buffer().is_err());
    assert_eq!(reader.position(), 0);
    fs::write(data.data_path(), &original)?;
    assert_eq!(reader.next_buffer()?.unwrap().as_slice(), &original[..120]);
    fs::write(data.data_path(), &original[..120])?;
    assert!(FileChannelBoundedData::open_existing(&base).is_err());
    fs::write(data.data_path(), &original)?;

    let index = fs::read(data.index_path())?;
    for byte in [0, 4, 5, 8, 13, 21, 25, 29, index.len() - 1] {
        let mut invalid = index.clone();
        invalid[byte] ^= 1;
        fs::write(data.index_path(), invalid)?;
        assert!(FileChannelBoundedData::open_existing(&base).is_err());
        assert!(data
            .create_reader()
            .and_then(|mut r| r.next_buffer())
            .is_err());
    }
    for len in [0, 1, index.len() - 30, index.len() - 1] {
        fs::write(data.index_path(), &index[..len])?;
        assert!(FileChannelBoundedData::open_existing(&base).is_err());
    }
    // Even a valid CRC cannot authorize a bogus offset or a huge allocation.
    for byte in [0, 5, 6, 10, 18] {
        let mut invalid = index.clone();
        invalid[byte] = 0xff;
        let checksum = crate::codec::crc32(&invalid[..26]);
        invalid[26..30].copy_from_slice(&checksum.to_be_bytes());
        fs::write(data.index_path(), invalid)?;
        assert!(FileChannelBoundedData::open_existing(&base).is_err());
    }
    data.release()?;
    dir.assert_empty();
    Ok(())
}

const OUTPUTS: u32 = 4;
const RECORDS: u32 = 400;

fn read_batch(view: &mut dyn ResultSubpartitionView, target: u32) -> Result<()> {
    let mut sequence = 0;
    for index in 0..RECORDS {
        if index == RECORDS / 2 {
            assert_eq!(
                view.peek_data_type(None)?,
                Some(DataType::PrioritizedEventBuffer)
            );
            let item = view.next_buffer()?.unwrap();
            assert_eq!(item.backlog, (RECORDS / 2) as usize);
            check_event(item, NetworkEvent::CancelCheckpoint(42), true, sequence);
            sequence += 1;
        }
        let item = view.next_buffer()?.unwrap();
        assert_eq!(item.backlog, (RECORDS - index - 1) as usize);
        assert_eq!(item.next_data_type, view.peek_data_type(None)?);
        check_record(item, target, index, sequence);
        sequence += 1;
    }
    for event in [NetworkEvent::EndOfData, NetworkEvent::EndOfPartition] {
        check_event(view.next_buffer()?.unwrap(), event, false, sequence);
        sequence += 1;
    }
    assert_eq!(view.peek_data_type(None)?, None);
    assert!(view.next_buffer()?.is_none());
    view.release_all_resources()?;
    assert!(view.is_released());
    assert!(view.next_buffer().is_err());
    Ok(())
}

#[test]
fn blocking_concurrent_writers_multi_round_batch_replay_and_recovery() -> Result<()> {
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let dir = TempDir::new();
        let id = id();
        let mut writer = BoundedBlockingResultPartition::new_with_compression(
            id,
            OUTPUTS,
            256,
            &dir.0,
            CompressionConfig::new(codec),
        )?;
        assert!(writer.emit_record(Bytes::new(), 0).is_err());
        writer.setup()?;
        assert!(writer.create_view(0).is_err());
        assert!(writer.emit_record(Bytes::new(), OUTPUTS).is_err());
        for start in [0, RECORDS / 2] {
            if start != 0 {
                writer.broadcast_event(NetworkEvent::CancelCheckpoint(42), true)?;
            }
            thread::scope(|scope| {
                for target in 0..OUTPUTS {
                    let mut producer = writer.clone();
                    scope.spawn(move || {
                        for index in start..start + RECORDS / 2 {
                            producer.emit_record(record(target, index), target).unwrap();
                        }
                    });
                }
            });
        }
        writer.flush_all()?;
        assert!(writer.create_subpartition_view(0).is_err());
        assert!(BoundedBlockingResultPartition::open_existing(id, OUTPUTS, &dir.0).is_err());
        writer.broadcast_event(NetworkEvent::EndOfData, false)?;
        writer.finish()?;
        writer.finish()?;
        assert!(writer.is_finished());
        assert!(writer.emit_record(Bytes::new(), 0).is_err());
        assert!(writer.create_view(OUTPUTS).is_err());
        assert_eq!(dir.files("index").len(), OUTPUTS as usize);
        for path in dir.files("data") {
            assert!(fs::metadata(path)?.len() < u64::from(RECORDS) * 100);
        }
        thread::scope(|scope| {
            for target in 0..OUTPUTS {
                for _ in 0..3 {
                    let writer = &writer;
                    scope.spawn(move || {
                        let mut view = writer.create_view(target).unwrap();
                        read_batch(&mut view, target).unwrap();
                    });
                }
            }
        });
        read_batch(&mut *writer.create_subpartition_view(0)?, 0)?;
        drop(writer);
        let mut recovered = BoundedBlockingResultPartition::open_existing(id, OUTPUTS, &dir.0)?;
        assert_eq!(recovered.partition_id(), id);
        assert!(recovered.is_finished());
        assert!(recovered.setup().is_err());
        for target in 0..OUTPUTS {
            read_batch(&mut recovered.create_view(target)?, target)?;
        }
        let mut held = recovered.create_view(1)?;
        recovered.release(None);
        assert!(held.is_released());
        assert!(held.next_buffer().is_err());
        assert!(recovered.create_view(0).is_err());
        dir.assert_empty();
    }
    Ok(())
}

#[test]
fn blocking_tiny_segments_and_creation_failure_preserve_existing_files() -> Result<()> {
    let dir = TempDir::new();
    let id = id();
    assert!(BoundedBlockingResultPartition::new(id, 0, 1, &dir.0).is_err());
    assert!(BoundedBlockingResultPartition::new(id, 1, 0, &dir.0).is_err());
    let mut writer = BoundedBlockingResultPartition::new(id, 2, 2, &dir.0)?;
    writer.setup()?;
    writer.broadcast_record(Bytes::new())?;
    writer.broadcast_record(Bytes::from_static(b"abc"))?;
    writer.broadcast_event(NetworkEvent::EndOfPartition, true)?;
    writer.finish()?;
    assert!(BoundedBlockingResultPartition::new(id, 2, 2, &dir.0).is_err());
    for target in 0..2 {
        let mut view = writer.create_view(target)?;
        let mut payload = Vec::new();
        for sequence in 0..6 {
            let item = view.next_buffer()?.unwrap();
            assert_eq!(item.sequence_number, sequence);
            payload.extend_from_slice(item.buffer.as_slice());
        }
        assert_eq!(payload, b"\0\0\0\0\0\0\0\x03abc");
        check_event(
            view.next_buffer()?.unwrap(),
            NetworkEvent::EndOfPartition,
            false,
            6,
        );
        assert!(view.next_buffer()?.is_none());
    }
    writer.try_release()?;
    let existing = dir.0.join("collision.index");
    fs::write(&existing, b"other job")?;
    assert!(FileChannelBoundedData::create(dir.0.join("collision")).is_err());
    assert!(dir.files("data").is_empty());
    assert_eq!(fs::read(existing)?, b"other job");
    Ok(())
}
