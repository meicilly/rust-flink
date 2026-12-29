use super::*;
use crate::HybridSpillingStrategy::{Full, Selective};
use std::time::Duration;

fn config(dir: &TempDir, strategy: HybridSpillingStrategy, budget: usize) -> HybridShuffleConfig {
    HybridShuffleConfig {
        memory_budget_bytes: budget,
        buffer_size: 256,
        spilling_strategy: strategy,
        data_dir: dir.0.clone(),
        compression: CompressionConfig::new(CompressionCodec::Lz4),
    }
}

// The waker is armed atomically with the empty check. No polling loop or
// artificial sleep is needed to let the producer catch up.
fn next_live(view: &mut dyn ResultSubpartitionView, probe: &Probe) -> BufferAndBacklog {
    loop {
        if let Some(kind) = view.peek_data_type(Some(&probe.waker)).unwrap() {
            let item = view.next_buffer().unwrap().unwrap();
            assert_eq!(item.buffer.data_type, kind);
            return item;
        }
        probe.wait();
    }
}

#[test]
fn selective_concurrent_consumers_finish_live_without_disk_io() -> Result<()> {
    let dir = TempDir::new();
    let mut writer = HsResultPartition::new(id(), OUTPUTS, config(&dir, Selective, 1 << 20))?;
    assert!(writer.emit_record(Bytes::new(), 0).is_err());
    writer.setup()?;
    run(writer.available())?;
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        for target in 0..OUTPUTS {
            for _ in 0..2 {
                let mut view = writer.create_view(target).unwrap();
                assert!(view.next_buffer().unwrap().is_none());
                let probe = Probe::new();
                assert_eq!(view.peek_data_type(Some(&probe.waker)).unwrap(), None);
                let tx = tx.clone();
                scope.spawn(move || {
                    probe.wait();
                    for index in 0..RECORDS {
                        check_record(next_live(&mut view, &probe), target, index, index);
                    }
                    tx.send(()).unwrap();
                    check_event(
                        next_live(&mut view, &probe),
                        NetworkEvent::EndOfPartition,
                        false,
                        RECORDS,
                    );
                    assert!(view.next_buffer().unwrap().is_none());
                });
            }
        }
        drop(tx);
        for target in 0..OUTPUTS {
            let mut producer = writer.clone();
            scope.spawn(move || {
                for index in 0..RECORDS {
                    producer.emit_record(record(target, index), target).unwrap();
                }
            });
        }
        for _ in 0..2 * OUTPUTS {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        assert!(!writer.is_finished());
        writer.finish().unwrap();
    });
    assert_eq!(
        writer.metrics(),
        HybridShuffleMetrics {
            memory_hits: u64::from(OUTPUTS * 2 * (RECORDS + 1)),
            ..HybridShuffleMetrics::default()
        }
    );
    assert_eq!(
        writer.memory_used_bytes(),
        OUTPUTS as usize * (RECORDS as usize * 196 + 4)
    );
    dir.assert_empty();
    let mut replay = writer.create_subpartition_view(0)?;
    check_record(replay.next_buffer()?.unwrap(), 0, 0, 0);
    writer.release(None);
    assert_eq!(writer.memory_used_bytes(), 0);
    assert!(replay.is_released());
    Ok(())
}

#[test]
fn slow_reader_reloads_while_fast_reader_and_writer_make_progress() -> Result<()> {
    for strategy in [Full, Selective] {
        let dir = TempDir::new();
        let id = id();
        let budget = 3 * 196;
        let mut config = config(&dir, strategy, budget);
        config.compression = CompressionConfig::new(CompressionCodec::Zstd);
        let mut writer = HsResultPartition::new(id, 1, config.clone())?;
        writer.setup()?;
        let mut fast = writer.create_view(0)?;
        let mut slow = writer.create_view(0)?;
        let (progress, observed) = mpsc::channel();
        let (start, resume) = mpsc::channel();
        let (loaded, reloaded) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let probe = Probe::new();
                for index in 0..RECORDS {
                    check_record(next_live(&mut fast, &probe), 0, index, index);
                    if index == 0 || index == RECORDS / 2 - 1 {
                        progress.send(index).unwrap();
                    }
                }
                check_event(
                    next_live(&mut fast, &probe),
                    NetworkEvent::EndOfData,
                    false,
                    RECORDS,
                );
                check_event(
                    next_live(&mut fast, &probe),
                    NetworkEvent::EndOfPartition,
                    false,
                    RECORDS + 1,
                );
            });
            scope.spawn(move || {
                let probe = Probe::new();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
                for index in 0..RECORDS {
                    check_record(next_live(&mut slow, &probe), 0, index, index);
                    if index == 0 {
                        loaded.send(()).unwrap();
                    }
                }
                check_event(
                    next_live(&mut slow, &probe),
                    NetworkEvent::EndOfData,
                    false,
                    RECORDS,
                );
                check_event(
                    next_live(&mut slow, &probe),
                    NetworkEvent::EndOfPartition,
                    false,
                    RECORDS + 1,
                );
                assert!(slow.next_buffer().unwrap().is_none());
            });
            for index in 0..RECORDS {
                writer.emit_record(record(0, index), 0).unwrap();
                assert!(writer.memory_used_bytes() <= budget);
                if index == 0 || index == RECORDS / 2 - 1 {
                    assert_eq!(
                        observed.recv_timeout(Duration::from_secs(5)).unwrap(),
                        index
                    );
                }
                if index == RECORDS / 2 - 1 {
                    assert_eq!(writer.memory_manager().consumed_watermark(0), Some(0));
                    assert_eq!(
                        writer.memory_manager().buffer_location(0, 0),
                        Some(HsBufferLocation::Disk)
                    );
                    assert!(writer.metrics().spilled_buffers >= u64::from(RECORDS / 2 - 3));
                    start.send(()).unwrap();
                    reloaded.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert!(writer.metrics().disk_reads >= 1);
                }
            }
            writer
                .broadcast_event(NetworkEvent::EndOfData, false)
                .unwrap();
            writer.finish().unwrap();
        });
        writer.finish()?;
        assert_eq!(writer.memory_manager().peak_memory_used_bytes(), budget);
        let metrics = writer.metrics();
        assert!(metrics.memory_hits > 0);
        assert_eq!(
            metrics.memory_hits + metrics.disk_reads,
            u64::from(2 * (RECORDS + 2))
        );
        assert_eq!(metrics.spilled_buffers, u64::from(RECORDS + 2));
        assert!(metrics.spilled_bytes < u64::from(RECORDS * 100));
        assert_eq!(
            metrics.spilled_bytes,
            fs::metadata(&dir.files("data")[0])?.len()
        );
        for _ in 0..2 {
            let mut replay = writer.create_view(0)?;
            for index in 0..RECORDS {
                let item = replay.next_buffer()?.unwrap();
                assert_eq!(item.backlog, (RECORDS - index - 1) as usize);
                check_record(item, 0, index, index);
            }
            check_event(
                replay.next_buffer()?.unwrap(),
                NetworkEvent::EndOfData,
                false,
                RECORDS,
            );
            check_event(
                replay.next_buffer()?.unwrap(),
                NetworkEvent::EndOfPartition,
                false,
                RECORDS + 1,
            );
        }
        drop(writer);
        config.compression = CompressionConfig::default();
        let mut recovered = HsResultPartition::open_existing(id, 1, config)?;
        assert!(recovered.is_finished());
        assert!(recovered.emit_record(Bytes::new(), 0).is_err());
        assert_eq!(recovered.memory_used_bytes(), 0);
        let mut replay = recovered.create_view(0)?;
        for index in 0..RECORDS {
            check_record(replay.next_buffer()?.unwrap(), 0, index, index);
        }
        check_event(
            replay.next_buffer()?.unwrap(),
            NetworkEvent::EndOfData,
            false,
            RECORDS,
        );
        check_event(
            replay.next_buffer()?.unwrap(),
            NetworkEvent::EndOfPartition,
            false,
            RECORDS + 1,
        );
        assert_eq!(recovered.metrics().disk_reads, u64::from(RECORDS + 2));
        recovered.release(None);
        assert!(replay.next_buffer().is_err());
        dir.assert_empty();
    }
    Ok(())
}

#[test]
fn spilling_modes_and_consumed_watermarks_control_which_buffer_is_evicted() -> Result<()> {
    for strategy in [Full, Selective] {
        let dir = TempDir::new();
        let mut writer = HsResultPartition::new(id(), 2, config(&dir, strategy, 392))?;
        writer.setup()?;
        let mut reader = writer.create_view(1)?;
        let lagging = writer.create_view(1)?;
        writer.emit_record(record(0, 0), 0)?;
        writer.emit_record(record(1, 0), 1)?;
        check_record(reader.next_buffer()?.unwrap(), 1, 0, 0);
        let manager = writer.memory_manager();
        let resident = if strategy == Full {
            HsBufferLocation::MemoryAndDisk
        } else {
            HsBufferLocation::Memory
        };
        assert_eq!(manager.buffer_location(0, 0), Some(resident));
        assert_eq!(manager.buffer_location(1, 0), Some(resident));
        assert_eq!(
            manager.metrics().spilled_buffers,
            if strategy == Full { 2 } else { 0 }
        );
        assert_eq!(manager.consumed_watermark(1), Some(0));
        drop(lagging);
        assert_eq!(manager.consumed_watermark(1), Some(1));
        // Queue 0 is older, but its head has not been consumed.
        writer.emit_record(record(0, 1), 0)?;
        assert_eq!(
            writer.memory_manager().buffer_location(1, 0),
            Some(HsBufferLocation::Disk)
        );
        assert_eq!(
            writer.memory_manager().buffer_location(0, 0),
            Some(resident)
        );
        assert_eq!(
            writer.metrics().spilled_buffers,
            if strategy == Full { 3 } else { 1 }
        );
        writer.finish()?;
        let mut view = writer.create_view(1)?;
        check_record(view.next_buffer()?.unwrap(), 1, 0, 0);
        check_event(
            view.next_buffer()?.unwrap(),
            NetworkEvent::EndOfPartition,
            false,
            1,
        );
        writer.try_release(None)?;
        dir.assert_empty();
    }
    Ok(())
}

#[test]
fn concurrent_same_output_writes_never_interleave_fragments_or_exceed_tiny_budget() -> Result<()> {
    let dir = TempDir::new();
    let mut config = config(&dir, Selective, 3);
    config.buffer_size = 5;
    let mut writer = HsResultPartition::new(id(), 2, config)?;
    writer.setup()?;
    thread::scope(|scope| {
        for producer_id in 0_u32..4 {
            let mut producer = writer.clone();
            scope.spawn(move || {
                for index in 0_u32..64 {
                    let bytes = [producer_id.to_be_bytes(), index.to_be_bytes()].concat();
                    producer.emit_record(bytes.into(), 0).unwrap();
                }
            });
        }
    });
    writer.broadcast_record(Bytes::new())?;
    writer.broadcast_event(NetworkEvent::CancelCheckpoint(1), true)?;
    writer.broadcast_event(NetworkEvent::EndOfPartition, false)?;
    assert!(writer.memory_manager().peak_memory_used_bytes() <= 3);
    assert!(writer.is_finished());
    let mut view = writer.create_view(0)?;
    let mut expected = [0u32; 4];
    for index in 0..256 {
        let mut frame = Vec::new();
        for part in 0..3 {
            let item = view.next_buffer()?.unwrap();
            assert_eq!(item.sequence_number, index * 3 + part);
            frame.extend_from_slice(item.buffer.as_slice());
        }
        assert_eq!(&frame[..4], &8u32.to_be_bytes());
        let producer = u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize;
        assert_eq!(&frame[8..], &expected[producer].to_be_bytes());
        expected[producer] += 1;
    }
    assert_eq!(expected, [64; 4]);
    for (mut view, sequence) in [(view, 768), (writer.create_view(1)?, 0)] {
        let item = view.next_buffer()?.unwrap();
        assert_eq!(item.buffer.as_slice(), [0; 4]);
        assert_eq!(item.next_data_type, Some(DataType::PrioritizedEventBuffer));
        check_event(
            view.next_buffer()?.unwrap(),
            NetworkEvent::CancelCheckpoint(1),
            true,
            sequence + 1,
        );
        check_event(
            view.next_buffer()?.unwrap(),
            NetworkEvent::EndOfPartition,
            false,
            sequence + 2,
        );
        assert!(view.next_buffer()?.is_none());
    }
    writer.release(None);
    dir.assert_empty();
    Ok(())
}
