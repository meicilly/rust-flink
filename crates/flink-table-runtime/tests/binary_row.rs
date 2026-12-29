use bytes::Bytes;
use flink_table_common::{Column, FieldValue as V, LogicalType as T, RowData, RowKind, Schema};
use flink_table_runtime::{encode_key, BinaryRowData};
use rh_common_error::{ErrorCode, Result};

fn schema(types: Vec<T>) -> Schema {
    Schema::new(
        types
            .into_iter()
            .enumerate()
            .map(|(i, ty)| Column::new(format!("f{i}"), ty))
            .collect(),
    )
}

#[test]
fn all_field_types_and_changelog_kinds_round_trip() -> Result<()> {
    let schema = schema(vec![
        T::Boolean,
        T::TinyInt,
        T::SmallInt,
        T::Int,
        T::BigInt,
        T::Float,
        T::Double,
        T::VarChar,
        T::VarBinary,
        T::Timestamp { precision: 3 },
        T::Int,
        T::VarChar,
        T::VarBinary,
    ]);
    let fields = vec![
        V::Boolean(true),
        V::TinyInt(i8::MIN),
        V::SmallInt(i16::MIN),
        V::Int(-42),
        V::BigInt(i64::MAX),
        V::Float(1.25),
        V::Double(-8.75),
        V::VarChar("澜🌊\0Flink".into()),
        V::VarBinary(vec![0, 128, 255, 2, 8, 0, 1, 3]),
        V::Timestamp(-16843000),
        V::Null,
        V::VarChar(String::new()),
        V::VarBinary(vec![]),
    ];
    for kind in [
        RowKind::Insert,
        RowKind::UpdateBefore,
        RowKind::UpdateAfter,
        RowKind::Delete,
    ] {
        let row = RowData::with_kind(kind, fields.clone());
        let data = BinaryRowData::encode(&row, &schema)?.into_bytes();
        assert_eq!(data[0], kind as u8);
        assert_eq!(&data[1..5], &13u32.to_be_bytes());
        assert_eq!(data.len() % 8, 0);
        let binary = BinaryRowData::from_bytes(data.clone(), &schema)?;
        assert_eq!(binary.kind(), kind);
        assert_eq!(binary.arity(), 13);
        assert_eq!(binary.get(7)?, fields[7]);
        assert_eq!(binary.get_bytes(11)?, Some(&[][..]));
        assert_eq!(binary.get_bytes(12)?, Some(&[][..]));
        assert_eq!(binary.decode()?, row);
        assert_eq!(
            binary.as_bytes(),
            BinaryRowData::encode(&row, &schema)?.as_bytes()
        );
        assert_eq!(
            encode_key(&binary.decode()?, &[8, 7, 3])?,
            encode_key(&row, &[8, 7, 3])?
        );
    }
    Ok(())
}

#[test]
fn bitmap_crosses_byte_and_word_boundaries_and_zeroes_slots() -> Result<()> {
    for n in [0, 1, 7, 8, 9, 24, 25, 63, 64, 65, 129] {
        let schema = schema(vec![T::Int; n]);
        let row = RowData::insert(
            (0..n)
                .map(|i| {
                    if i % 3 != 1 {
                        V::Null
                    } else {
                        V::Int(i as i32)
                    }
                })
                .collect(),
        );
        let data = BinaryRowData::encode(&row, &schema)?.into_bytes();
        let slots = (5 + n.div_ceil(8)).next_multiple_of(8);
        assert_eq!(data.len(), slots + n * 8);
        let binary = BinaryRowData::from_bytes(data.clone(), &schema)?;
        for i in 0..n {
            let null = row.fields[i].is_null();
            assert_eq!(binary.is_null_at(i)?, null);
            assert_eq!(data[5 + i / 8] & (1 << (i % 8)) != 0, null);
            if null {
                assert_eq!(&data[slots + 8 * i..slots + 8 * (i + 1)], &[0; 8]);
            }
        }
        assert!(binary.is_null_at(n).is_err());
        assert!(binary.get(n).is_err());
        assert_eq!(binary.decode()?, row);
    }
    Ok(())
}

#[test]
fn inline_and_external_values_borrow_the_original_allocation() -> Result<()> {
    let schema = schema(vec![T::VarChar, T::VarBinary, T::VarBinary]);
    let row = RowData::insert(vec![
        V::VarChar("1234567".into()),
        V::VarBinary(vec![17; 9]),
        V::Null,
    ]);
    let data = BinaryRowData::encode(&row, &schema)?.into_bytes();
    assert_eq!(data.len(), 8 + 3 * 8 + 16);
    let binary = BinaryRowData::from_bytes(data.clone(), &schema)?;
    assert_eq!(binary.get_bytes(0)?.unwrap().as_ptr(), data[9..].as_ptr());
    assert_eq!(binary.get_bytes(1)?.unwrap().as_ptr(), data[32..].as_ptr());
    assert_eq!(binary.get_bytes(2)?, None);
    assert!(binary.get_bytes(3).is_err());
    Ok(())
}

#[test]
fn floating_point_payloads_survive_bit_for_bit() -> Result<()> {
    let schema = schema(vec![T::Float, T::Double, T::Double]);
    let row = RowData::insert(vec![
        V::Float(-0.0),
        V::Double(f64::from_bits(0xfff8000000000042)),
        V::Double(f64::INFINITY),
    ]);
    let bytes = BinaryRowData::encode(&row, &schema)?.into_bytes();
    let decoded = BinaryRowData::from_bytes(bytes.clone(), &schema)?.decode()?;
    assert_eq!(
        BinaryRowData::encode(&decoded, &schema)?.into_bytes(),
        bytes
    );
    Ok(())
}

#[test]
fn invalid_schema_and_nullability_are_errors() -> Result<()> {
    let required = Schema::new(vec![Column::new("id", T::Int).not_null()]);
    for fields in [vec![], vec![V::Null], vec![V::BigInt(5)]] {
        assert!(BinaryRowData::encode(&RowData::insert(fields), &required).is_err());
    }
    let nullable = schema(vec![T::Int]);
    let data = BinaryRowData::encode(&RowData::insert(vec![V::Null]), &nullable)?.into_bytes();
    assert!(BinaryRowData::from_bytes(data, &required).is_err());
    let decimal = schema(vec![T::Decimal {
        precision: 9,
        scale: 2,
    }]);
    assert!(BinaryRowData::encode(&RowData::insert(vec![V::BigInt(1)]), &decimal).is_err());
    let row = BinaryRowData::encode(&RowData::insert(vec![V::Int(0)]), &required)?;
    assert!(row.get_bytes(0).is_err());
    assert!(BinaryRowData::from_bytes(row.into_bytes(), &decimal).is_err());
    Ok(())
}

#[test]
fn every_truncation_and_extra_data_is_rejected() -> Result<()> {
    let schema = schema(vec![T::VarBinary, T::VarChar, T::Boolean]);
    let row = RowData::insert(vec![
        V::VarBinary(vec![13; 137]),
        V::VarChar("小".into()),
        V::Boolean(false),
    ]);
    let bytes = BinaryRowData::encode(&row, &schema)?.into_bytes();
    for end in 0..bytes.len() {
        let err = BinaryRowData::from_bytes(bytes.slice(..end), &schema).unwrap_err();
        assert_eq!(err.code, ErrorCode::Serialization, "prefix {end}");
    }
    let mut extra = bytes.to_vec();
    extra.extend([0; 8]);
    assert!(BinaryRowData::from_bytes(extra.into(), &schema).is_err());
    Ok(())
}

#[test]
fn corrupt_offsets_utf8_flags_and_padding_are_rejected() -> Result<()> {
    let schema = schema(vec![T::Boolean, T::VarChar, T::VarChar, T::Int]);
    let row = RowData::insert(vec![
        V::Boolean(true),
        V::VarChar("short".into()),
        V::VarChar("123456789".into()),
        V::Null,
    ]);
    let bytes = BinaryRowData::encode(&row, &schema)?.into_bytes();
    for (i, b) in [
        (0, 4),
        (1, 255),
        (4, 8),
        (5, 0x88),
        (6, 1),
        (8, 2),
        (9, 1),
        (16, 0x88),
        (17, 0xff),
        (23, 1),
        (27, 8),
        (28, 0xff),
        (31, 0),
        (32, 1),
        (40, 0xff),
        (55, 1),
    ] {
        let mut bad = bytes.to_vec();
        bad[i] = b;
        assert!(
            BinaryRowData::from_bytes(Bytes::from(bad), &schema).is_err(),
            "byte {i}"
        );
    }
    Ok(())
}

#[test]
fn projected_binary_key_matches_generic_key_for_sparse_variable_rows() -> Result<()> {
    let schema = schema(vec![
        T::VarChar,
        T::Double,
        T::Int,
        T::VarBinary,
        T::VarBinary,
        T::VarChar,
    ]);
    let row = RowData::with_kind(
        RowKind::UpdateBefore,
        vec![
            V::VarChar("a\0b".into()),
            V::Double(-0.0),
            V::Int(-13),
            V::Null,
            V::VarBinary(vec![0, 0, 7, 1, 8, 255, 0, 3]),
            V::VarChar("long payload".into()),
        ],
    );
    let binary = BinaryRowData::encode(&row, &schema)?;
    for columns in [&[4, 2, 0, 3, 5, 1][..], &[3, 4], &[2, 2], &[]] {
        assert_eq!(binary.encode_key(columns)?, encode_key(&row, columns)?);
    }
    assert!(binary.encode_key(&[6]).is_err());
    Ok(())
}
