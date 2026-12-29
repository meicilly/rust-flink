//! The bridge exposes SQL projections in the planner description. Keep the
//! scalar/JSON wire representation through native input conversions. RowData
//! serializers describe the table exchange, not ScalarFunction.eval arguments.
use super::SourceRecords;
use flink_runtime_control::JobVertex;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::Value;

fn invalid(detail: &str) -> RhError {
    RhError::new(
        ErrorCode::Config,
        format!("unsupported SQL scalar input: {detail}"),
    )
}

// Split a planner list without splitting a quoted literal or a nested CAST.
fn list(text: &str) -> Result<Vec<&str>> {
    let mut result = Vec::new();
    let mut start = 0;
    let mut depth = 0_usize;
    let mut quoted = false;
    for (i, ch) in text.char_indices() {
        match ch {
            '\'' => quoted = !quoted,
            _ if quoted => {}
            '(' | '{' => depth += 1,
            ')' | '}' => depth = depth.checked_sub(1).ok_or_else(|| invalid(text))?,
            ',' if depth == 0 => {
                result.push(text[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    if quoted || depth != 0 {
        return Err(invalid(text));
    }
    if !text.is_empty() {
        result.push(text[start..].trim());
    }
    Ok(result)
}

fn literal(text: &str) -> Option<Value> {
    if let Some(s) = text.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Some(Value::String(s.replace("''", "'")));
    }
    match text {
        "NULL" => Some(Value::Null),
        "TRUE" => Some(Value::Bool(true)),
        "FALSE" => Some(Value::Bool(false)),
        _ => serde_json::from_str(text).ok(),
    }
}

pub(super) fn values(vertex: &JobVertex) -> Result<Option<SourceRecords>> {
    let Some((_, rows)) = vertex
        .metadata
        .get("m16.description")
        .and_then(|description| description.split_once(":Values(tuples=[["))
    else {
        return Ok(None);
    };
    let rows = rows.strip_suffix("]])").ok_or_else(|| invalid(rows))?;
    let mut records = Vec::new();
    for row in list(rows)? {
        let cells = row
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(|| invalid(row))?;
        let mut values = list(cells)?
            .into_iter()
            .map(|v| literal(v).ok_or_else(|| invalid(v)))
            .collect::<Result<Vec<_>>>()?;
        let value = if values.len() == 1 {
            values.remove(0)
        } else {
            Value::Array(values)
        };
        records.push(value.to_string().into_bytes());
    }
    Ok(Some(SourceRecords::Bytes(records)))
}

enum Argument {
    Literal(Value),
    Column(String, usize),
}

pub(crate) struct Projection(Vec<Argument>);

impl Projection {
    pub(super) fn parse(vertex: &JobVertex, source: Option<&JobVertex>) -> Result<Option<Self>> {
        if vertex.metadata.get("m16.udf_method").map(String::as_str) != Some("eval") {
            return Ok(None);
        }
        let Some((_, select)) = vertex
            .metadata
            .get("m16.description")
            .and_then(|d| d.split_once("Calc(select=["))
        else {
            return Ok(None);
        };
        let (_, call) = select.split_once('(').ok_or_else(|| invalid(select))?;
        let select = call.strip_suffix("])").ok_or_else(|| invalid(select))?;
        let (args, suffix) = select.rsplit_once(')').ok_or_else(|| invalid(select))?;
        if !suffix.is_empty() && !suffix.starts_with(" AS ") {
            return Err(invalid(select));
        }
        let mut columns = source
            .and_then(|v| v.metadata.get("m16.description"))
            .and_then(|s| s.split_once("fields=["))
            .and_then(|(_, fields)| fields.split_once(']'))
            .map(|(fields, _)| {
                fields
                    .split(',')
                    .map(|s| s.trim().to_owned())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let mut projection = Vec::new();
        for item in list(args)? {
            // ScalarInvoker handles numeric widening according to the actual
            // Java method signature, including CAST(n AS BIGINT).
            let arg = item
                .strip_prefix("CAST(")
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.split_once(" AS "))
                .map_or(item, |(name, _)| name);
            if let Some(value) = literal(arg) {
                projection.push(Argument::Literal(value));
            } else if !arg.is_empty()
                && arg
                    .chars()
                    .all(|c| c.is_alphanumeric() || "_$.".contains(c))
            {
                let index = columns.iter().position(|s| s == arg).unwrap_or_else(|| {
                    columns.push(arg.to_owned());
                    columns.len() - 1
                });
                projection.push(Argument::Column(arg.to_owned(), index));
            } else {
                return Err(invalid(item));
            }
        }
        Ok(Some(Self(projection)))
    }

    pub(crate) fn arguments(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let row = match serde_json::from_slice::<Value>(bytes) {
            Ok(row) => row,
            Err(_) => Value::String(
                std::str::from_utf8(bytes)
                    .map_err(|_| invalid("binary data in scalar input"))?
                    .to_owned(),
            ),
        };
        let args = self
            .0
            .iter()
            .map(|arg| match arg {
                Argument::Literal(value) => Ok(value),
                Argument::Column(name, index) => match &row {
                    Value::Object(map) => map.get(name),
                    Value::Array(values) => values.get(*index),
                    _ => (*index == 0).then_some(&row),
                }
                .ok_or_else(|| invalid(name)),
            })
            .collect::<Result<Vec<_>>>()?;
        serde_json::to_vec(&args).map_err(|e| invalid(&e.to_string()))
    }
}
