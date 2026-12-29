use crate::{protocol, OperationStatus, Result, ResultKind, RowKind};
use serde::Deserialize;
use serde_json::Value;

// The gateway's public status and result enums only implement Serialize.
// RowKind also uses different names on the REST wire than in Table API serde.
#[derive(Deserialize)]
#[serde(remote = "OperationStatus", rename_all = "SCREAMING_SNAKE_CASE")]
enum StatusWire {
    Initialized,
    Pending,
    Running,
    Finished,
    Canceled,
    Closed,
    Error,
}

#[derive(Deserialize)]
pub(super) struct Status {
    #[serde(with = "StatusWire")]
    pub status: OperationStatus,
}

#[derive(Deserialize)]
#[serde(remote = "ResultKind", rename_all = "SCREAMING_SNAKE_CASE")]
enum ResultKindWire {
    Success,
    SuccessWithContent,
}

#[derive(Deserialize)]
#[serde(remote = "RowKind", rename_all = "SCREAMING_SNAKE_CASE")]
enum RowKindWire {
    Insert,
    UpdateBefore,
    UpdateAfter,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultColumn {
    pub name: String,
    /// Flink's logicalType descriptor, including nullability, precision, etc.
    pub logical_type: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ResultRow {
    #[serde(with = "RowKindWire")]
    pub kind: RowKind,
    /// Values in rowFormat=JSON. SQL NULL is distinct from the string "NULL".
    pub fields: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementResult {
    pub columns: Vec<ResultColumn>,
    pub data: Vec<ResultRow>,
    pub is_query_result: bool,
    pub result_kind: ResultKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rows {
    columns: Vec<ResultColumn>,
    data: Vec<ResultRow>,
    row_format: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Ready {
    results: Rows,
    is_query_result: bool,
    #[serde(with = "ResultKindWire")]
    result_kind: ResultKind,
}

impl Ready {
    pub fn append(self, output: &mut Option<StatementResult>) -> Result<()> {
        let Rows {
            columns,
            data,
            row_format,
        } = self.results;
        if row_format != "JSON" || data.iter().any(|row| row.fields.len() != columns.len()) {
            return Err(protocol("Invalid result format or row arity"));
        }
        if let Some(previous) = output {
            if previous.columns != columns
                || previous.result_kind != self.result_kind
                || previous.is_query_result != self.is_query_result
            {
                return Err(protocol("Gateway result metadata changed between pages"));
            }
            previous.data.extend(data);
        } else {
            *output = Some(StatementResult {
                columns,
                data,
                result_kind: self.result_kind,
                is_query_result: self.is_query_result,
            });
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "resultType",
    rename_all = "SCREAMING_SNAKE_CASE",
    rename_all_fields = "camelCase"
)]
pub(super) enum Page {
    NotReady {
        next_result_uri: String,
    },
    Payload {
        #[serde(flatten)]
        result: Ready,
        next_result_uri: String,
    },
    Eos {
        #[serde(flatten)]
        result: Ready,
        next_result_uri: Option<String>,
    },
}
