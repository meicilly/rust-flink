//! Ordered, self-delimiting keys for grouping, windowing and materialization.

use crate::column;
use flink_table_common::{FieldValue as V, RowData};
use rh_common_error::Result;

/// Encode only the selected fields in the supplied order, ignoring RowKind.
/// For a fixed schema, lexicographic byte order is ascending SQL order, NULL
/// first. Both signs of zero have one encoding, as do all NaN payloads.
pub fn encode_key(row: &RowData, columns: &[usize]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    append_key(&mut out, row, columns)?;
    Ok(out)
}

pub(crate) fn append_key(out: &mut Vec<u8>, row: &RowData, columns: &[usize]) -> Result<()> {
    for &index in columns {
        append_field(out, column(row, index)?);
    }
    Ok(())
}

pub(crate) fn encode_fields(fields: &[V]) -> Vec<u8> {
    let mut out = Vec::new();
    for field in fields {
        append_field(&mut out, field);
    }
    out
}

pub(crate) fn ordered_i64(value: i64) -> [u8; 8] {
    (value ^ i64::MIN).to_be_bytes()
}

// A zero in the value becomes 00 ff. The 00 00 terminator sorts before
// every continuation of a prefix, even when the next field is non-null.
pub(crate) fn append_variable(out: &mut Vec<u8>, bytes: &[u8], binary: bool) {
    out.push(if binary { 9 } else { 8 });
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(0xff);
        }
    }
    out.extend([0, 0]);
}

pub(crate) fn append_field(out: &mut Vec<u8>, field: &V) {
    let canonical = match field {
        V::Float(n) if n.is_nan() => &V::Float(f32::NAN),
        V::Double(n) if n.is_nan() => &V::Double(f64::NAN),
        V::Float(n) if *n == 0.0 => &V::Float(0.0),
        V::Double(n) if *n == 0.0 => &V::Double(0.0),
        v => v,
    };
    append_value(out, canonical);
}

// Payloads in the sink history must preserve signed zero and NaN bits.
// Canonicalization applies only when comparing or addressing rows.
pub(crate) fn encode_payload(fields: &[V]) -> Vec<u8> {
    let mut out = Vec::new();
    for field in fields {
        append_value(&mut out, field);
    }
    out
}

fn append_value(out: &mut Vec<u8>, field: &V) {
    // The type tag also distinguishes NULL from every non-null value.
    match field {
        V::Null => out.push(0),
        V::Boolean(v) => out.extend([1, u8::from(*v)]),
        V::TinyInt(v) => out.extend([2, (v ^ i8::MIN) as u8]),
        V::SmallInt(v) => {
            out.push(3);
            out.extend((v ^ i16::MIN).to_be_bytes());
        }
        V::Int(v) => {
            out.push(4);
            out.extend((v ^ i32::MIN).to_be_bytes());
        }
        V::BigInt(v) => {
            out.push(5);
            out.extend(ordered_i64(*v));
        }
        V::Float(v) => {
            out.push(6);
            let bits = v.to_bits();
            let ordered = if bits >> 31 != 0 {
                !bits
            } else {
                bits ^ (1 << 31)
            };
            out.extend(ordered.to_be_bytes());
        }
        V::Double(v) => {
            out.push(7);
            let bits = v.to_bits();
            let ordered = if bits >> 63 != 0 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            out.extend(ordered.to_be_bytes());
        }
        V::VarChar(v) => append_variable(out, v.as_bytes(), false),
        V::VarBinary(v) => append_variable(out, v, true),
        V::Timestamp(v) => {
            out.push(10);
            out.extend(ordered_i64(*v));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_table_common::RowKind;

    #[test]
    fn order_across_numeric_boundaries_and_nulls() {
        use V::*;
        for values in [
            vec![
                Null,
                TinyInt(i8::MIN),
                TinyInt(-1),
                TinyInt(0),
                TinyInt(127),
            ],
            vec![
                Null,
                SmallInt(-32768),
                SmallInt(-1),
                SmallInt(0),
                SmallInt(32767),
            ],
            vec![Null, Int(i32::MIN), Int(-1), Int(0), Int(1), Int(i32::MAX)],
            vec![
                Null,
                BigInt(i64::MIN),
                BigInt(-1),
                BigInt(0),
                BigInt(i64::MAX),
            ],
            vec![Null, Timestamp(-1), Timestamp(0), Timestamp(1)],
            vec![
                Null,
                Float(-10.5),
                Float(-1.0),
                Float(0.0),
                Float(f32::INFINITY),
            ],
            vec![
                Null,
                Double(f64::NEG_INFINITY),
                Double(-0.5),
                Double(0.0),
                Double(3.0),
                Double(f64::NAN),
            ],
            vec![Null, Boolean(false), Boolean(true)],
        ] {
            let keys = values
                .iter()
                .map(|x| encode_fields(std::slice::from_ref(x)));
            assert!(keys.is_sorted_by(|a, b| a < b));
        }
    }

    #[test]
    fn tuple_boundaries_and_embedded_zeroes() {
        let key =
            |s: &str, b: &[u8]| encode_fields(&[V::VarChar(s.into()), V::VarBinary(b.to_vec())]);
        assert!(key("", &[255]) < key("\0", &[]));
        assert!(key("a", &[255]) < key("a\0", &[]));
        assert!(key("a\0", &[0]) < key("a\0", &[0, 0]));
        assert!(key("az", &[]) < key("b", &[]));
        assert_ne!(key("a", b"bc"), key("ab", b"c"));
        assert_ne!(
            encode_fields(&[V::Null]),
            encode_fields(&[V::VarBinary(vec![])])
        );
    }

    #[test]
    fn projected_key_is_independent_of_kind_and_other_fields() -> Result<()> {
        let a = RowData::insert(vec![V::Float(-0.0), V::Int(1), V::Double(f64::NAN)]);
        let b = RowData::with_kind(
            RowKind::Delete,
            vec![V::Float(0.0), V::Null, V::Double(-f64::NAN)],
        );
        assert_eq!(encode_key(&a, &[2, 0])?, encode_key(&b, &[2, 0])?);
        assert_ne!(encode_key(&a, &[2, 0])?, encode_key(&a, &[0, 2])?);
        assert!(encode_key(&a, &[])?.is_empty());
        assert!(encode_key(&a, &[3]).is_err());
        Ok(())
    }
}
