use crate::{
    decode_arrow_ipc_stream as decode, encode_arrow_ipc_batches as encode_many,
    encode_arrow_ipc_stream as encode, ArrowArray as A, ArrowDataType as T, ArrowField,
    ArrowRecordBatch as Batch, ArrowSchema, ArrowValues,
};
use flink_table_common::{FieldValue as F, RowData};
use rh_common_error::{ErrorCode, Result};
use serde_json::json;

fn schema() -> ArrowSchema {
    ArrowSchema::new(vec![
        ArrowField::new("id", T::Int64, true),
        ArrowField::new("ok", T::Boolean, true),
        ArrowField::new("note", T::Utf8, true),
        ArrowField::new("d", T::Float64, true),
    ])
}

fn mixed() -> Result<Batch> {
    Batch::new(
        schema(),
        vec![
            A::int64(vec![Some(1), None, Some(-3)]),
            A::boolean(vec![Some(true), Some(false), None]),
            A::utf8(vec![Some("水".into()), Some(String::new()), None]),
            A::float64(vec![Some(0.125), None, Some(-9.0)]),
        ],
    )
}

#[test]
fn columnar_row_and_named_json_conversions_agree() -> Result<()> {
    let batch = mixed()?;
    assert_eq!(batch.columns()[0].validity(), [0b101]);
    assert_eq!(batch.columns()[1].null_count(), 1);
    let rows = batch.to_rows();
    assert_eq!(
        rows[1],
        RowData::insert(vec![
            F::Null,
            F::Boolean(false),
            F::VarChar("".into()),
            F::Null
        ])
    );
    assert_eq!(Batch::from_rows(schema(), &rows)?, batch);
    let json = batch.to_json_rows()?;
    assert_eq!(json[0], json!({"id":1, "d":0.125, "ok":true, "note":"水"}));
    assert_eq!(Batch::from_json_rows(schema(), &json)?, batch);
    assert_eq!(
        Batch::from_json_rows(schema(), &[json!([1, true, "水", 0.125])])?.to_rows(),
        rows[..1]
    );
    Ok(())
}

#[test]
fn arrow_stream_has_one_schema_multiple_batches_and_eos() -> Result<()> {
    let empty = Batch::from_rows(schema(), &[])?;
    let batches = [empty.clone(), mixed()?, empty.clone(), mixed()?];
    let bytes = encode_many(&batches)?;
    assert_eq!(&bytes[..4], &[0xff; 4]);
    assert_eq!(bytes.len() % 8, 0);
    assert_eq!(&bytes[bytes.len() - 8..], &[255, 255, 255, 255, 0, 0, 0, 0]);
    assert_eq!(decode(&bytes)?, batches);
    assert_eq!(decode(&encode(&empty)?)?, [empty]);
    let mut schema_only = bytes[..message_end(&bytes, 0)].to_vec();
    schema_only.extend_from_slice(&bytes[bytes.len() - 8..]);
    assert!(decode(&schema_only)?.is_empty());
    Ok(())
}

#[test]
fn validity_boolean_and_utf8_offsets_cross_byte_boundaries() -> Result<()> {
    let rows: Vec<_> = (0..19)
        .map(|i| {
            json!([
                i64::MIN + i,
                if i % 4 == 1 { None } else { Some(i % 3 == 0) },
                if i % 4 == 2 { None } else { Some("🌊字\0") },
                i as f64 + 0.5,
            ])
        })
        .collect();
    let batch = Batch::from_json_rows(schema(), &rows)?;
    assert_eq!(batch.columns()[1].validity(), [0xdd, 0xdd, 5]);
    assert_eq!(batch.columns()[0].validity(), &[] as &[u8]);
    assert_eq!(decode(&encode(&batch)?)?, [batch]);
    Ok(())
}

#[test]
fn float_bits_survive_and_nonfinite_json_is_rejected() -> Result<()> {
    let batch = Batch::new(
        ArrowSchema::new(vec![ArrowField::new("d", T::Float64, false)]),
        vec![A::float64(vec![
            Some(-0.0),
            Some(f64::INFINITY),
            Some(f64::from_bits(0x7ff8000000000042)),
        ])],
    )?;
    let bytes = encode(&batch)?;
    assert_eq!(encode(&decode(&bytes)?[0])?, bytes);
    assert!(batch.to_json_rows().is_err());
    Ok(())
}

#[test]
fn invalid_columns_widths_nullability_and_schema_changes_fail() -> Result<()> {
    let schema = ArrowSchema::new(vec![ArrowField::new("a", T::Int64, false)]);
    assert!(A::new(ArrowValues::Boolean(vec![true]), vec![1, 0]).is_err());
    assert!(Batch::new(schema.clone(), vec![]).is_err());
    assert!(Batch::new(schema.clone(), vec![A::int64(vec![None])]).is_err());
    assert!(Batch::new(schema.clone(), vec![A::boolean(vec![Some(true)])]).is_err());
    assert!(Batch::from_json_rows(schema.clone(), &[json!({"b":1})]).is_err());
    assert!(Batch::from_json_rows(schema.clone(), &[json!([1.2])]).is_err());
    assert!(Batch::from_rows(schema.clone(), &[RowData::insert(vec![])]).is_err());
    let mut cols = mixed()?.columns().to_vec();
    cols[1] = A::boolean(vec![]);
    assert!(Batch::new(mixed()?.schema().clone(), cols).is_err());
    assert!(encode_many(&[mixed()?, Batch::from_rows(schema, &[])?]).is_err());
    assert!(encode_many(&[]).is_err());
    Ok(())
}

fn message_end(bytes: &[u8], pos: usize) -> usize {
    pos + 8 + u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap()) as usize
}

#[test]
fn every_truncation_and_corrupt_metadata_or_buffer_is_rejected() -> Result<()> {
    let batch = Batch::new(
        ArrowSchema::new(vec![ArrowField::new("s", T::Utf8, true)]),
        vec![A::utf8(vec![Some("水".into()), None, Some("abc".into())])],
    )?;
    let bytes = encode(&batch)?;
    for end in 0..bytes.len() {
        assert_eq!(
            decode(&bytes[..end]).unwrap_err().code,
            ErrorCode::Serialization
        );
    }
    let record = message_end(&bytes, 0);
    let body = message_end(&bytes, record);
    let eos = bytes.len() - 8;
    // The body contains 8 bytes of padded validity, 16 bytes of i32 offsets
    // and 6 UTF-8 bytes padded to 8. The last three metadata structs are buffers.
    for (pos, value) in [
        (0, 0),
        (4, 1),
        (7, 255),
        (8, 255),
        (record, 0),
        (record + 8, 0),
        (body - 48, 1),
        (body - 32, 0),
        (body - 24, 255),
        (body - 16, 255),
        (body, 7),
        (body + 8, 1),
        (body + 12, 2),
        (body + 16, 1),
        (body + 20, 255),
        (body + 24, 255),
        (eos, 0),
        (eos + 4, 8),
    ] {
        let mut bad = bytes.clone();
        bad[pos] = value;
        assert!(decode(&bad).is_err(), "accepted corruption at {pos}");
    }
    let mut bad = bytes;
    bad.push(0);
    assert!(decode(&bad).is_err());
    Ok(())
}

#[test]
fn decodes_independent_arrow_js_v5_stream_with_shared_vtables() -> Result<()> {
    // Apache Arrow JS 18.1.0 tableToIPC(mixed, "stream"). Includes 64-byte
    // bitmaps, a padded string buffer and negative vtable displacements.
    let hex = concat!(
        "ffffffff180100001000000000000a0010000e00070008000a0000000000000110000000000004000800080000000400",
        "080000000400000004000000ac0000006c0000003c0000000400000074ffffff14000000000000011400000000000003",
        "1800000001000000640000000000000000000600080006000600000000000200a8ffffff140000000000000118000000",
        "0000000514000000040000006e6f74650000000000000000d8ffffffd4ffffff14000000000000011400000000000006",
        "14000000020000006f6b00000000000004000400040000001000180004000b001300140000000c001000000014000000",
        "0000000114000000000000021800000002000000696400000000000008000c0008000700080000000000000140000000",
        "ffffffff2801000014000000000000000c00160014000f00100004000c00000088010000000000000000000310000000",
        "04000a0018000c00080004000a00000014000000a8000000030000000000000000000000090000000000000000000000",
        "400000000000000040000000000000001800000000000000580000000000000040000000000000009800000000000000",
        "4000000000000000d8000000000000004000000000000000180100000000000010000000000000002801000000000000",
        "080000000000000030010000000000004000000000000000700100000000000018000000000000000000000004000000",
        "030000000000000001000000000000000300000000000000010000000000000003000000000000000100000000000000",
        "030000000000000001000000000000000500000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000",
        "fdffffffffffffff03000000000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000000000000300000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000030000000300000003000000e6b0b4000000000005000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000c03f000000000000000000000000000022c0ffffffff00000000",
    );
    let bytes: Vec<_> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    assert_eq!(decode(&bytes)?, [mixed()?]);
    Ok(())
}
