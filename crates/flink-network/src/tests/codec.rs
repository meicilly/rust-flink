use super::*;
use flink_core::{
    DataType, IntSerializer, LatencyMarker, OperatorID, StreamRecord, TypeSerializer, Watermark,
    WatermarkStatus,
};

#[test]
fn stream_elements_match_flink_big_endian_wire_samples() -> Result<()> {
    let codec = StreamElementCodec::new(IntSerializer);
    let cases: Vec<(StreamElement<i32>, &[u8])> = vec![
        (
            StreamElement::Record(StreamRecord::new(257)),
            &[1, 0, 0, 1, 1],
        ),
        (
            StreamElement::Record(StreamRecord::with_timestamp(-2, 3)),
            &[0, 0, 0, 0, 0, 0, 0, 0, 3, 255, 255, 255, 254],
        ),
        (
            StreamElement::Watermark(Watermark(i64::MIN)),
            &[2, 128, 0, 0, 0, 0, 0, 0, 0],
        ),
        (
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
            &[4, 0, 0, 0, 0],
        ),
        (
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            &[4, 255, 255, 255, 255],
        ),
        (
            StreamElement::LatencyMarker(LatencyMarker {
                marked_time: 42,
                operator_id: OperatorID::from_parts(7, 9),
                subtask_index: SubtaskIndex(11),
            }),
            &[
                3, 0, 0, 0, 0, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0,
                0, 11,
            ],
        ),
    ];
    let mut stream = Vec::new();
    for (value, wire) in &cases {
        assert_eq!(codec.encode(value)?, *wire);
        let buffer = codec.to_buffer(value)?;
        assert_eq!(buffer.data_type, DataType::DataBuffer);
        assert_eq!(codec.from_buffer(&buffer)?, *value);
        for end in 0..wire.len() {
            assert_eq!(
                error_code(codec.decode(&wire[..end])),
                ErrorCode::Serialization
            );
        }
        codec.serialize(value, &mut stream)?;
    }
    let mut bytes = &stream[..];
    for (value, _) in cases {
        assert_eq!(codec.deserialize(&mut bytes)?, value);
    }
    assert!(bytes.is_empty());
    Ok(())
}

#[test]
fn malformed_or_mistyped_stream_elements_are_rejected() -> Result<()> {
    let codec = StreamElementSerializer::new(IntSerializer);
    for invalid in [&[5][..], &[4, 0, 0, 0, 1], &[1, 0, 0, 0, 4, 0]] {
        assert_eq!(error_code(codec.decode(invalid)), ErrorCode::Serialization);
    }
    let mut buffer = codec.to_buffer(&StreamElement::Watermark(Watermark::MAX_WATERMARK))?;
    assert_eq!(
        error_code(EventSerializer::from_buffer(&buffer)),
        ErrorCode::Serialization
    );
    buffer.data_type = DataType::DataBufferWithClearEnd;
    assert_eq!(
        codec.from_buffer(&buffer)?,
        StreamElement::Watermark(Watermark::MAX_WATERMARK)
    );
    buffer.compressed = true;
    assert_eq!(
        error_code(codec.from_buffer(&buffer)),
        ErrorCode::Serialization
    );
    let mut event = EventSerializer::to_buffer(&NetworkEvent::EndOfPartition, false);
    assert_eq!(
        error_code(codec.from_buffer(&event)),
        ErrorCode::Serialization
    );
    event.compressed = true;
    assert_eq!(
        error_code(EventSerializer::from_buffer(&event)),
        ErrorCode::Serialization
    );
    Ok(())
}

#[test]
fn barriers_match_flink_layout_and_priority_flags() -> Result<()> {
    for (b, alignment, kind) in [
        (barrier(42), 1, DataType::AlignedCheckpointBarrier),
        (barrier(42).as_unaligned(), 2, DataType::EventBuffer),
    ] {
        let event = NetworkEvent::Barrier(b);
        let mut wire = vec![
            0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 42, 255, 255, 255, 255, 255, 255, 255, 249, 0, 255,
            255, 255, 255, alignment, 127, 255, 255, 255, 255, 255, 255, 255,
        ];
        assert_eq!(EventSerializer::encode(&event), wire);
        assert_eq!(EventSerializer::data_type(&event, false), kind);
        let buffer = EventSerializer::to_buffer(&event, true);
        assert_eq!(buffer.data_type, DataType::PrioritizedEventBuffer);
        assert_eq!(EventSerializer::from_buffer(&buffer)?, event);
        for end in 0..wire.len() {
            assert_eq!(
                error_code(EventSerializer::decode(&wire[..end])),
                ErrorCode::Serialization
            );
        }
        for position in [20, 24, 25, 33] {
            let mut bad = wire.clone();
            bad[position] = 4;
            assert_eq!(
                error_code(EventSerializer::decode(&bad)),
                ErrorCode::Serialization
            );
        }
        wire.extend([0; 4]);
        assert_eq!(EventSerializer::decode(&wire)?, event);
        wire.push(0);
        assert!(EventSerializer::decode(&wire).is_err());
        let announcement = NetworkEvent::BarrierAnnouncement {
            barrier: b,
            sequence_number: -2,
        };
        let bytes = EventSerializer::encode(&announcement);
        assert_eq!(&bytes[..8], &[0, 0, 0, 6, 255, 255, 255, 254]);
        assert_eq!(EventSerializer::decode(&bytes)?, announcement);
    }
    Ok(())
}

#[test]
fn terminal_cancel_and_task_event_payloads() -> Result<()> {
    let cases: Vec<(NetworkEvent, DataType, &[u8])> = vec![
        (
            NetworkEvent::EndOfPartition,
            DataType::EndOfPartition,
            &[0, 0, 0, 0],
        ),
        (
            NetworkEvent::EndOfData,
            DataType::EndOfData,
            &[0, 0, 0, 8, 0],
        ),
        (
            NetworkEvent::CancelCheckpoint(123),
            DataType::EventBuffer,
            &[0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 123],
        ),
        (
            EventSerializer::java_task("A\0\u{10000}", &[4, 2])?,
            DataType::EventBuffer,
            &[
                0, 0, 0, 3, 0, 9, 65, 192, 128, 237, 160, 128, 237, 176, 128, 4, 2,
            ],
        ),
    ];
    for (event, kind, wire) in cases {
        let buffer = EventSerializer::to_buffer(&event, false);
        assert_eq!(buffer.as_slice(), wire);
        assert_eq!(buffer.data_type, kind);
        assert_eq!(EventSerializer::from_buffer(&buffer)?, event);
    }
    assert_eq!(
        EventSerializer::decode(&[0, 0, 0, 8, 1])?,
        NetworkEvent::EndOfData
    );
    for bad in [
        &[1, 2, 3][..],
        &[0, 0, 0, 8, 2],
        &[0, 0, 0, 0, 0],
        &[0, 0, 0, 4, 0],
        &[0, 0, 0, 9],
        &[0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0],
    ] {
        assert_eq!(
            error_code(EventSerializer::decode(bad)),
            ErrorCode::Serialization
        );
    }
    assert!(EventSerializer::java_task("", &[]).is_err());
    assert!(EventSerializer::java_task(&"a".repeat(65536), &[]).is_err());
    Ok(())
}

#[test]
fn writing_pooled_buffers_preserves_the_recycler_and_rejects_shared_views() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(1, 64)?;
    let pool = global.create_buffer_pool(1, 1)?;
    let codec = StreamElementCodec::new(IntSerializer);
    let value = StreamElement::Record(StreamRecord::new(5));
    let mut buf = pool.request_buffer()?.unwrap();
    let mut shared = buf.slice(0..4)?;
    assert!(codec.write_to_buffer(&value, &mut buf).is_err());
    drop(buf);
    assert!(codec.write_to_buffer(&value, &mut shared).is_err());
    drop(shared);
    let mut buf = pool.request_buffer()?.unwrap();
    codec.write_to_buffer(&value, &mut buf)?;
    assert_eq!(codec.from_buffer(&buf)?, value);
    assert_eq!(buf.readable_bytes(), 5);
    drop(buf);
    let mut buf = pool.request_buffer()?.unwrap();
    assert_eq!(buf.readable_bytes(), 64);
    let event = NetworkEvent::Barrier(barrier(5));
    EventSerializer::write_to_buffer(&event, false, &mut buf)?;
    assert_eq!(EventSerializer::from_buffer(&buf)?, event);
    assert_eq!(buf.readable_bytes(), 34);
    drop(buf);
    assert_eq!(pool.available_segments(), 1);
    Ok(())
}
