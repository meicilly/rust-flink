//! Scalar conversions shared by the JSON object and CSV record formats.

mod base64;
mod timestamp;

use crate::{invalid, Column, RowData, RowKind, Schema, L, V};
use rh_common_error::{Result, RhError};

pub(crate) fn check_row(format: &str, schema: &Schema, row: &RowData) -> Result<()> {
    if row.kind != RowKind::Insert {
        return Err(invalid(format, "only INSERT rows are supported"));
    }
    if row.arity() != schema.columns.len() {
        return Err(invalid(format, "row does not match schema width"));
    }
    Ok(())
}

pub(crate) fn field_error(column: &Column) -> RhError {
    invalid(
        "row",
        format!(
            "invalid {:?} value for column '{}'",
            column.data_type, column.name
        ),
    )
}

pub(crate) fn parse_field(
    column: &Column,
    text: Option<&str>,
    timestamp_separator: char,
) -> Result<V> {
    let Some(text) = text else {
        return if column.nullable {
            Ok(V::Null)
        } else {
            Err(field_error(column))
        };
    };
    let bad = || field_error(column);
    Ok(match column.data_type {
        L::Boolean if text.eq_ignore_ascii_case("true") => V::Boolean(true),
        L::Boolean if text.eq_ignore_ascii_case("false") => V::Boolean(false),
        L::Boolean => return Err(bad()),
        L::TinyInt => V::TinyInt(text.parse().map_err(|_| bad())?),
        L::SmallInt => V::SmallInt(text.parse().map_err(|_| bad())?),
        L::Int => V::Int(text.parse().map_err(|_| bad())?),
        L::BigInt => V::BigInt(text.parse().map_err(|_| bad())?),
        L::Float => V::Float(
            text.parse::<f32>()
                .ok()
                .filter(|n| n.is_finite())
                .ok_or_else(bad)?,
        ),
        L::Double => V::Double(
            text.parse::<f64>()
                .ok()
                .filter(|n| n.is_finite())
                .ok_or_else(bad)?,
        ),
        L::VarChar => V::VarChar(text.into()),
        L::VarBinary => V::VarBinary(base64::decode(text).ok_or_else(bad)?),
        L::Timestamp { precision } => {
            V::Timestamp(timestamp::parse(text, precision, timestamp_separator).ok_or_else(bad)?)
        }
        L::Decimal { precision, scale } => {
            V::BigInt(parse_decimal(text, precision, scale).ok_or_else(bad)?)
        }
    })
}

pub(crate) fn format_field(
    column: &Column,
    value: &V,
    timestamp_separator: char,
) -> Result<Option<String>> {
    Ok(Some(match (&column.data_type, value) {
        (_, V::Null) if column.nullable => return Ok(None),
        (L::Boolean, V::Boolean(v)) => v.to_string(),
        (L::TinyInt, V::TinyInt(v)) => v.to_string(),
        (L::SmallInt, V::SmallInt(v)) => v.to_string(),
        (L::Int, V::Int(v)) => v.to_string(),
        (L::BigInt, V::BigInt(v)) => v.to_string(),
        (L::Float, V::Float(v)) if v.is_finite() => v.to_string(),
        (L::Double, V::Double(v)) if v.is_finite() => v.to_string(),
        (L::VarChar, V::VarChar(v)) => v.clone(),
        (L::VarBinary, V::VarBinary(v)) => base64::encode(v),
        (L::Timestamp { precision }, V::Timestamp(v)) => {
            timestamp::format(*v, *precision, timestamp_separator)
                .ok_or_else(|| field_error(column))?
        }
        (L::Decimal { precision, scale }, V::BigInt(v)) => {
            format_decimal(*v, *precision, *scale).ok_or_else(|| field_error(column))?
        }
        _ => return Err(field_error(column)),
    }))
}

// Decimal is the unscaled i64 in RowData. Shift the decimal point with
// integer arithmetic so neither the CSV codec nor exponent input needs f64.
fn parse_decimal(text: &str, precision: u8, scale: u8) -> Option<i64> {
    if precision == 0 || scale > precision {
        return None;
    }
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((n, e)) => (n, e.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let sign = if mantissa.starts_with('-') { -1 } else { 1 };
    let unsigned = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let mut n = 0_i128;
    for digit in whole.bytes().chain(fraction.bytes()) {
        if !digit.is_ascii_digit() {
            return None;
        }
        n = n.checked_mul(10)?.checked_add(i128::from(digit - b'0'))?;
    }
    if n == 0 {
        return Some(0);
    }
    let shift = exponent
        .checked_add(i32::from(scale))?
        .checked_sub(i32::try_from(fraction.len()).ok()?)?;
    let factor = 10_i128.checked_pow(shift.unsigned_abs())?;
    if shift < 0 {
        if n % factor != 0 {
            return None;
        }
        n /= factor;
    } else {
        n = n.checked_mul(factor)?;
    }
    if n.ilog10() >= u32::from(precision) {
        return None;
    }
    i64::try_from(n * sign).ok()
}

fn format_decimal(value: i64, precision: u8, scale: u8) -> Option<String> {
    let digits = value.unsigned_abs().to_string();
    if scale > precision || digits.len() > usize::from(precision) {
        return None;
    }
    if scale == 0 {
        return Some(value.to_string());
    }
    let width = usize::from(scale) + 1;
    let mut text = format!("{digits:0>width$}");
    text.insert(text.len() - usize::from(scale), '.');
    if value < 0 {
        text.insert(0, '-');
    }
    Some(text)
}
