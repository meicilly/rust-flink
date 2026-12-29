//! The gateway describes each column once per page. JSON numbers alone cannot
//! distinguish INT from BIGINT, or FLOAT from DOUBLE.
use crate::{
    protocol, temporal, Column, FieldValue, LogicalType, Result, RowData, RowKind, Schema,
};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResultType {
    NotReady,
    Payload,
    Eos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResultKind {
    Success,
    SuccessWithContent,
}

#[derive(Debug, PartialEq)]
pub struct ResultPage {
    pub result_type: ResultType,
    pub next_token: Option<u64>,
    pub is_query_result: bool,
    pub result_kind: ResultKind,
    pub schema: Schema,
    pub data: Vec<RowData>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Response {
    result_type: ResultType,
    next_result_uri: Option<String>,
    is_query_result: Option<bool>,
    result_kind: Option<ResultKind>,
    results: Option<Results>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Results {
    columns: Vec<ColumnInfo>,
    row_format: String,
    data: Vec<Row>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ColumnInfo {
    name: String,
    logical_type: TypeInfo,
}

#[derive(Deserialize)]
struct TypeInfo {
    #[serde(rename = "type")]
    root: String,
    nullable: bool,
    precision: Option<u8>,
    scale: Option<u8>,
}

#[derive(Deserialize)]
struct Row {
    kind: String,
    fields: Vec<Value>,
}

impl Response {
    pub fn decode(self, prefix: &str, token: u64) -> Result<ResultPage> {
        // Never forward a gateway-supplied URI to a socket. Resolve just the
        // continuation token, scoped to this session and operation.
        let next_token = self
            .next_result_uri
            .as_deref()
            .map(|uri| {
                uri.strip_prefix(prefix)
                    .and_then(|s| s.split('?').next())
                    .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| protocol("Invalid nextResultUri"))
            })
            .transpose()?;
        match (self.result_type, next_token) {
            (ResultType::NotReady, Some(next)) if next == token => {
                return Ok(ResultPage {
                    result_type: self.result_type,
                    next_token,
                    is_query_result: false,
                    result_kind: ResultKind::Success,
                    schema: Schema::new(vec![]),
                    data: vec![],
                });
            }
            (ResultType::Payload, Some(next)) if next > token => {}
            (ResultType::Eos, None) => {}
            _ => return Err(protocol("Invalid result continuation token")),
        }
        let results = self.results.ok_or_else(|| protocol("Missing results"))?;
        if results.row_format != "JSON"
            || (self.result_type == ResultType::Eos && !results.data.is_empty())
        {
            return Err(protocol("Unexpected result format or nonempty EOS"));
        }
        let columns = results
            .columns
            .into_iter()
            .map(ColumnInfo::decode)
            .collect::<Result<Vec<_>>>()?;
        let data = results
            .data
            .into_iter()
            .map(|row| row.decode(&columns))
            .collect::<Result<_>>()?;
        Ok(ResultPage {
            result_type: self.result_type,
            next_token,
            is_query_result: self
                .is_query_result
                .ok_or_else(|| protocol("Missing isQueryResult"))?,
            result_kind: self
                .result_kind
                .ok_or_else(|| protocol("Missing resultKind"))?,
            schema: Schema::new(columns),
            data,
        })
    }
}

impl ColumnInfo {
    fn decode(self) -> Result<Column> {
        use LogicalType::*;
        let ty = self.logical_type;
        let data_type = match (ty.root.as_str(), ty.precision, ty.scale) {
            ("BOOLEAN", ..) => Boolean,
            ("TINYINT", ..) => TinyInt,
            ("SMALLINT", ..) => SmallInt,
            ("INTEGER", ..) => Int,
            ("BIGINT", ..) => BigInt,
            ("FLOAT", ..) => Float,
            ("DOUBLE", ..) => Double,
            ("VARCHAR", ..) => VarChar,
            ("VARBINARY", ..) => VarBinary,
            ("TIMESTAMP_WITHOUT_TIME_ZONE", Some(precision @ 0..=9), _) => Timestamp { precision },
            ("DECIMAL", Some(precision @ 1..=38), Some(scale)) if scale <= precision => {
                Decimal { precision, scale }
            }
            _ => {
                return Err(protocol(format!(
                    "Invalid or unsupported logical type {}",
                    ty.root
                )))
            }
        };
        Ok(Column {
            name: self.name,
            data_type,
            nullable: ty.nullable,
        })
    }
}

impl Row {
    fn decode(self, columns: &[Column]) -> Result<RowData> {
        let kind = match self.kind.as_str() {
            "INSERT" => RowKind::Insert,
            "UPDATE_BEFORE" => RowKind::UpdateBefore,
            "UPDATE_AFTER" => RowKind::UpdateAfter,
            "DELETE" => RowKind::Delete,
            _ => return Err(protocol(format!("Invalid row kind {}", self.kind))),
        };
        if self.fields.len() != columns.len() {
            return Err(protocol("Gateway row and schema have different arity"));
        }
        let fields = self
            .fields
            .into_iter()
            .zip(columns)
            .map(|(value, column)| {
                decode_field(value, &column.data_type).ok_or_else(|| {
                    protocol(format!(
                        "Invalid {:?} value in {}",
                        column.data_type, column.name
                    ))
                })
            })
            .collect::<Result<_>>()?;
        Ok(RowData::with_kind(kind, fields))
    }
}

fn decode_field(value: Value, ty: &LogicalType) -> Option<FieldValue> {
    use FieldValue as F;
    use LogicalType as L;
    if value.is_null() {
        return Some(F::Null);
    }
    Some(match ty {
        L::Boolean => F::Boolean(value.as_bool()?),
        L::TinyInt => F::TinyInt(value.as_i64()?.try_into().ok()?),
        L::SmallInt => F::SmallInt(value.as_i64()?.try_into().ok()?),
        L::Int => F::Int(value.as_i64()?.try_into().ok()?),
        L::BigInt => F::BigInt(value.as_i64()?),
        L::Float => {
            let n = value.as_f64()? as f32;
            if !n.is_finite() {
                return None;
            }
            F::Float(n)
        }
        L::Double => F::Double(value.as_f64()?),
        L::VarChar => F::VarChar(value.as_str()?.into()),
        L::VarBinary => F::VarBinary(match value {
            Value::String(s) => base64(&s)?,
            _ => serde_json::from_value(value).ok()?,
        }),
        L::Timestamp { .. } => F::Timestamp(temporal::timestamp_millis(value.as_str()?)?),
        // flink-table-common has no decimal FieldValue. Keep its textual form
        // and the declared precision/scale in the accompanying metadata.
        L::Decimal { .. } => F::VarChar(match value {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s,
            _ => return None,
        }),
    })
}

// Jackson encodes byte[] as Base64. The Rust gateway uses arrays of bytes.
fn base64(text: &str) -> Option<Vec<u8>> {
    if text.len() % 4 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    let mut bits = 0u32;
    let mut count = 0;
    let data = text.trim_end_matches('=');
    if text.len() - data.len() > 2 {
        return None;
    }
    for byte in data.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = (bits << 6) | u32::from(value);
        count += 6;
        if count >= 8 {
            count -= 8;
            bytes.push((bits >> count) as u8);
        }
    }
    (bits & ((1 << count) - 1) == 0).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_wire_values() {
        use FieldValue as F;
        use LogicalType as L;
        for (ty, value, expected) in [
            (L::TinyInt, json!(-128), F::TinyInt(-128)),
            (L::SmallInt, json!(32000), F::SmallInt(32000)),
            (L::Int, json!(2), F::Int(2)),
            (L::BigInt, json!(i64::MAX), F::BigInt(i64::MAX)),
            (L::Float, json!(1.25), F::Float(1.25)),
            (L::Double, json!(1.5), F::Double(1.5)),
            (L::VarBinary, json!([0, 255]), F::VarBinary(vec![0, 255])),
            (L::VarBinary, json!("AP8="), F::VarBinary(vec![0, 255])),
            (
                L::Timestamp { precision: 3 },
                json!("1969-12-31T23:59:59.999"),
                F::Timestamp(-1),
            ),
            (
                L::Decimal {
                    precision: 8,
                    scale: 2,
                },
                json!("5.60"),
                F::VarChar("5.60".into()),
            ),
        ] {
            assert_eq!(decode_field(value, &ty), Some(expected));
            assert_eq!(decode_field(Value::Null, &ty), Some(F::Null));
        }
        assert_eq!(decode_field(json!(128), &L::TinyInt), None);
        assert_eq!(decode_field(json!("no"), &L::Boolean), None);
    }

    #[test]
    fn continuation_is_scoped_and_makes_progress() {
        let decode = |kind, uri| {
            serde_json::from_value::<Response>(json!({
                "resultType":kind, "nextResultUri": uri
            }))
            .unwrap()
            .decode("/v2/result/", 0)
        };
        assert_eq!(
            decode("NOT_READY", "/v2/result/0?rowFormat=JSON")
                .unwrap()
                .next_token,
            Some(0)
        );
        assert!(decode("NOT_READY", "/v2/other/0").is_err());
        assert!(decode("PAYLOAD", "/v2/result/0").is_err());
        assert!(decode("EOS", "/v2/result/1").is_err());
    }
}
