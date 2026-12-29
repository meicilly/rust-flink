use super::descriptor;
use crate::{
    decode_frame, decode_record_batch, decode_row_batch, encode_frame, encode_record_batch,
    encode_row_batch, ControlRequest, ControlResponse, Frame, FrameDecoder,
    InMemoryWorkerTransport, PythonConfigOptions, PythonWorkerTransport, WorkerChannel,
    FRAME_HEADER_LEN, MAGIC_VERSION,
};
use flink_table_common::{FieldValue as F, RowData, RowKind};
use rh_common_error::{ErrorCode, Result};

const LIMIT: usize = 4096;

fn frames() -> Vec<Frame> {
    let mut frames = Vec::new();
    for request in [
        ControlRequest::RegisterUdf(descriptor("uppercase")),
        ControlRequest::StartBundle,
        ControlRequest::FinishBundle,
        ControlRequest::Shutdown,
    ] {
        frames.push(Frame::ControlRequest {
            instruction_id: 0x01020304,
            request,
        });
    }
    for response in [
        ControlResponse::Ack,
        ControlResponse::BundleFinished,
        ControlResponse::Error {
            code: 123,
            message: "UDF failed 🌊".into(),
        },
    ] {
        frames.push(Frame::ControlResponse {
            instruction_id: u32::MAX,
            response,
        });
    }
    frames.push(Frame::DataElement {
        bundle_id: 99,
        transform_id: "α".into(),
        payload: vec![0, 255, 2],
        is_last_in_bundle: true,
    });
    frames.push(Frame::DataElement {
        bundle_id: 0,
        transform_id: "empty".into(),
        payload: Vec::new(),
        is_last_in_bundle: false,
    });
    frames.push(Frame::TimerElement {
        bundle_id: 7,
        timestamp_ms: -2,
        key: vec![0, 1, 234],
    });
    frames
}

#[test]
fn every_control_opcode_data_and_timer_round_trip() -> Result<()> {
    for frame in frames() {
        let bytes = encode_frame(&frame, LIMIT)?;
        assert_eq!(
            u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize,
            bytes.len() - FRAME_HEADER_LEN
        );
        assert_eq!(bytes[4], MAGIC_VERSION);
        assert_eq!(&bytes[6..10], &frame.id().to_be_bytes());
        assert_eq!(decode_frame(&bytes, bytes.len())?, frame);
    }
    Ok(())
}

#[test]
fn wire_layout_is_big_endian_and_payload_length_excludes_header() -> Result<()> {
    let frames = frames();
    assert_eq!(
        encode_frame(&frames[1], LIMIT)?,
        [0, 0, 0, 1, 0xf1, 1, 1, 2, 3, 4, 2]
    );
    assert_eq!(
        encode_frame(&frames[7], LIMIT)?,
        [0, 0, 0, 10, 0xf1, 3, 0, 0, 0, 99, 0, 0, 0, 2, 0xce, 0xb1, 1, 0, 255, 2,]
    );
    assert_eq!(
        encode_frame(&frames[9], LIMIT)?,
        [0, 0, 0, 11, 0xf1, 4, 0, 0, 0, 7, 255, 255, 255, 255, 255, 255, 255, 254, 0, 1, 234,]
    );
    Ok(())
}

#[test]
fn incremental_decoder_handles_split_and_coalesced_frames() -> Result<()> {
    let expected = frames();
    let mut stream = Vec::new();
    for frame in &expected {
        stream.extend(encode_frame(frame, LIMIT)?);
    }
    for chunk_size in [1, 2, 3, 4, 7, 10, 11, 29, 59, stream.len()] {
        let mut decoder = FrameDecoder::new(LIMIT);
        let mut decoded = Vec::new();
        assert!(decoder.push(&[])?.is_empty());
        for chunk in stream.chunks(chunk_size) {
            decoded.extend(decoder.push(chunk)?);
        }
        decoder.finish()?;
        assert_eq!(decoded, expected, "chunk size {chunk_size}");
    }
    Ok(())
}

#[test]
fn truncation_at_every_byte_is_reported_at_eof() -> Result<()> {
    for frame in frames() {
        let bytes = encode_frame(&frame, LIMIT)?;
        for end in 0..bytes.len() {
            let partial = &bytes[..end];
            assert!(decode_frame(partial, LIMIT).is_err());
            let mut decoder = FrameDecoder::new(LIMIT);
            assert!(decoder.push(partial)?.is_empty());
            assert_eq!(decoder.finish().is_ok(), end == 0);
        }
    }
    Ok(())
}

#[test]
fn frame_limit_applies_before_payload_arrives_and_per_frame() -> Result<()> {
    let frame = frames().remove(7);
    let bytes = encode_frame(&frame, LIMIT)?;
    let limit = bytes.len() - 1;
    assert_eq!(
        encode_frame(&frame, limit).unwrap_err().code,
        ErrorCode::Serialization
    );
    assert!(decode_frame(&bytes, limit).is_err());
    let mut decoder = FrameDecoder::new(limit);
    assert!(decoder.push(&bytes[..3])?.is_empty());
    assert!(decoder.push(&bytes[3..4]).is_err());
    assert!(FrameDecoder::new(LIMIT)
        .push(&u32::MAX.to_be_bytes())
        .is_err());
    let mut decoder = FrameDecoder::new(bytes.len());
    assert_eq!(decoder.push(&bytes.repeat(2))?, [frame.clone(), frame]);
    Ok(())
}

#[test]
fn descriptor_encoding_honors_the_same_frame_size_limit() -> Result<()> {
    let mut udf = descriptor("opaque");
    udf.serialized_fn = vec![255; 1024];
    let frame = Frame::ControlRequest {
        instruction_id: 7,
        request: ControlRequest::RegisterUdf(udf),
    };
    let encoded = encode_frame(&frame, 8192)?;
    assert_eq!(encode_frame(&frame, encoded.len())?, encoded);
    for limit in [FRAME_HEADER_LEN, 64, encoded.len() - 1] {
        let error = encode_frame(&frame, limit).unwrap_err();
        assert_eq!(error.code, ErrorCode::Serialization);
        assert!(error.message.contains("limit"));
    }
    Ok(())
}

#[test]
fn corrupt_headers_and_payloads_are_rejected_without_panics() -> Result<()> {
    let frames = frames();
    for (index, offset, value) in [
        (1, 4, 0xf2),
        (1, 5, 0xff),
        (1, 10, 9),
        (4, 10, 0),
        (0, 11, b'!'),
        (6, 15, 255),
        (7, 10, 0xff),
        (7, 14, 0xff),
        (7, 16, 2),
    ] {
        let mut bytes = encode_frame(&frames[index], LIMIT)?;
        bytes[offset] = value;
        assert_eq!(
            decode_frame(&bytes, LIMIT).unwrap_err().code,
            ErrorCode::Serialization
        );
        assert!(FrameDecoder::new(LIMIT).push(&bytes).is_err());
    }
    let mut bytes = encode_frame(&frames[1], LIMIT)?;
    bytes.push(0);
    assert!(decode_frame(&bytes, LIMIT).is_err());
    bytes[3] = 2;
    assert!(decode_frame(&bytes, LIMIT).is_err());
    for (kind, body) in [
        (1, vec![]),
        (2, vec![3, 0]),
        (3, vec![0; 5]),
        (4, vec![0; 7]),
    ] {
        let mut bytes = vec![0, 0, 0, body.len() as u8, MAGIC_VERSION, kind, 0, 0, 0, 0];
        bytes.extend(body);
        assert!(decode_frame(&bytes, LIMIT).is_err());
    }
    Ok(())
}

#[test]
fn record_batches_preserve_boundaries_and_reject_impossible_counts() -> Result<()> {
    let records = vec![vec![], vec![0, 1, 2], vec![255; 100]];
    let bytes = encode_record_batch(&records)?;
    assert_eq!(decode_record_batch(&bytes)?, records);
    assert_eq!(encode_record_batch(&[])?, [0; 4]);
    for end in 0..bytes.len() {
        assert!(decode_record_batch(&bytes[..end]).is_err());
    }
    assert!(decode_record_batch(&[255; 4]).is_err());
    assert!(decode_record_batch(&[0, 0, 0, 1, 255, 255, 255, 255]).is_err());
    assert!(decode_record_batch(&[0; 5]).is_err());
    Ok(())
}

#[test]
fn row_batch_preserves_all_field_types_and_changelog_kinds() -> Result<()> {
    let rows = vec![
        RowData::insert(vec![
            F::Null,
            F::Boolean(true),
            F::TinyInt(-1),
            F::SmallInt(i16::MIN),
            F::Int(-42),
            F::BigInt(i64::MAX),
            F::Float(-0.0),
            F::Double(f64::INFINITY),
            F::VarChar("水".into()),
            F::VarBinary(vec![0, 255]),
            F::Timestamp(-100),
        ]),
        RowData::with_kind(RowKind::UpdateBefore, vec![F::Boolean(false)]),
        RowData::with_kind(RowKind::UpdateAfter, vec![F::Int(2)]),
        RowData::with_kind(RowKind::Delete, vec![]),
    ];
    let bytes = encode_row_batch(&rows)?;
    assert_eq!(decode_row_batch(&bytes)?, rows);
    assert_eq!(encode_row_batch(&decode_row_batch(&bytes)?)?, bytes);
    for end in 0..bytes.len() {
        assert!(decode_row_batch(&bytes[..end]).is_err());
    }
    Ok(())
}

#[test]
fn row_batch_rejects_invalid_tags_lengths_and_trailing_bytes() -> Result<()> {
    let bytes = encode_row_batch(&[RowData::insert(vec![F::Boolean(true)])])?;
    for offset in [0, 4, 5, 9, 10] {
        let mut corrupt = bytes.clone();
        corrupt[offset] = 255;
        assert!(decode_row_batch(&corrupt).is_err());
    }
    assert!(decode_row_batch(&[0; 5]).is_err());
    Ok(())
}

#[tokio::test]
async fn stream_eof_distinguishes_clean_close_from_partial_frame() -> Result<()> {
    let (mut sender, receiver) = InMemoryWorkerTransport::pair(256)?;
    let mut channel = WorkerChannel::new(receiver, &PythonConfigOptions::default());
    let frame = frames().remove(1);
    let mut bytes = encode_frame(&frame, LIMIT)?.repeat(2);
    bytes.extend_from_slice(&[0, 0, 0]);
    sender.send_bytes(&bytes).await?;
    sender.shutdown().await?;
    assert_eq!(channel.recv().await?, Some(frame.clone()));
    assert_eq!(channel.recv().await?, Some(frame));
    assert_eq!(
        channel.recv().await.unwrap_err().code,
        ErrorCode::Serialization
    );
    let (mut sender, receiver) = InMemoryWorkerTransport::pair(1)?;
    let mut channel = WorkerChannel::new(receiver, &PythonConfigOptions::default());
    sender.shutdown().await?;
    assert!(channel.recv().await?.is_none());
    Ok(())
}
