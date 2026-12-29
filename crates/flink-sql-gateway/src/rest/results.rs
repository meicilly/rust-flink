use crate::{
    invalid, Column, FieldValue, GatewayResult, LogicalType, OperationHandle, ResultType, RowData,
    RowKind, SessionHandle, SqlGatewayService,
};
use serde_json::{json, Value};

pub(super) async fn fetch(
    service: &SqlGatewayService,
    session: SessionHandle,
    operation: OperationHandle,
    token: u64,
    query: &str,
) -> GatewayResult<Value> {
    let mut max_rows = None;
    let mut format = None;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (key, value) = pair
            .split_once('=')
            .ok_or_else(|| invalid("Invalid result query"))?;
        match key {
            "maxRows" if max_rows.is_none() => {
                max_rows = Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| invalid("Invalid maxRows"))?,
                );
            }
            "rowFormat" if format.is_none() && matches!(value, "JSON" | "PLAIN_TEXT") => {
                format = Some(value)
            }
            _ => return Err(invalid(format!("Invalid result parameter {key}"))),
        }
    }
    let format = format.unwrap_or("JSON");
    let page = service
        .fetch_results(session, operation, token, max_rows.unwrap_or(1000))
        .await?;
    let mut response = json!({"resultType": page.result_type});
    if let Some(next) = page.next_token {
        let mut uri = format!(
            "/v2/sessions/{session}/operations/{operation}/result/{next}?rowFormat={format}"
        );
        if let Some(limit) = max_rows {
            uri.push_str(&format!("&maxRows={limit}"));
        }
        response["nextResultUri"] = Value::String(uri);
    }
    if page.result_type != ResultType::NotReady {
        let columns: Vec<_> = page.schema.columns.iter().map(column_info).collect();
        let data: Vec<_> = page
            .data
            .iter()
            .map(|row| row_json(row, format == "PLAIN_TEXT"))
            .collect();
        response["isQueryResult"] = json!(page.is_query_result);
        response["resultKind"] = json!(page.result_kind);
        response["results"] = json!({"columns":columns, "rowFormat":format, "data":data});
    }
    Ok(response)
}

fn column_info(column: &Column) -> Value {
    use LogicalType::*;
    let mut ty = json!({"nullable":column.nullable});
    let name = match column.data_type {
        Boolean => "BOOLEAN",
        TinyInt => "TINYINT",
        SmallInt => "SMALLINT",
        Int => "INTEGER",
        BigInt => "BIGINT",
        Float => "FLOAT",
        Double => "DOUBLE",
        VarChar | VarBinary => {
            ty["length"] = json!(i32::MAX);
            if column.data_type == VarChar {
                "VARCHAR"
            } else {
                "VARBINARY"
            }
        }
        Timestamp { precision } => {
            ty["precision"] = json!(precision);
            "TIMESTAMP_WITHOUT_TIME_ZONE"
        }
        Decimal { precision, scale } => {
            ty["precision"] = json!(precision);
            ty["scale"] = json!(scale);
            "DECIMAL"
        }
    };
    ty["type"] = json!(name);
    json!({"name":column.name, "logicalType":ty, "comment":null})
}

fn row_json(row: &RowData, text: bool) -> Value {
    let kind = match row.kind {
        RowKind::Insert => "INSERT",
        RowKind::UpdateBefore => "UPDATE_BEFORE",
        RowKind::UpdateAfter => "UPDATE_AFTER",
        RowKind::Delete => "DELETE",
    };
    let fields: Vec<_> = row
        .fields
        .iter()
        .map(|field| {
            use FieldValue::*;
            let value = match field {
                Null => Value::Null,
                Boolean(v) => json!(v),
                TinyInt(v) => json!(v),
                SmallInt(v) => json!(v),
                Int(v) => json!(v),
                BigInt(v) => json!(v),
                Float(v) => json!(v),
                Double(v) => json!(v),
                VarChar(v) => json!(v),
                VarBinary(v) => json!(v),
                Timestamp(v) => Value::String(timestamp(*v, text)),
            };
            if text && !value.is_null() && !value.is_string() {
                Value::String(value.to_string())
            } else {
                value
            }
        })
        .collect();
    json!({"kind":kind, "fields":fields})
}

// TIMESTAMP is a wall-clock value with no zone. Split at midnight with
// Euclidean division, then use March-based 400-year Gregorian cycles.
fn timestamp(millis: i64, text: bool) -> String {
    let days = millis.div_euclid(86_400_000) + 719_468;
    let era = days.div_euclid(146_097);
    let day = days.rem_euclid(146_097);
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (year * 365 + year / 4 - year / 100);
    let month = (5 * ordinal + 2) / 153;
    let day = ordinal - (153 * month + 2) / 5 + 1;
    let year = year + era * 400 + i64::from(month >= 10);
    let month = (month + 2) % 12 + 1;
    let seconds = millis.rem_euclid(86_400_000) / 1000;
    let sep = if text { ' ' } else { 'T' };
    let mut result = format!(
        "{year:04}-{month:02}-{day:02}{sep}{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    let fraction = millis.rem_euclid(1000);
    if fraction != 0 {
        result.push_str(format!(".{fraction:03}").trim_end_matches('0'));
    }
    result
}
