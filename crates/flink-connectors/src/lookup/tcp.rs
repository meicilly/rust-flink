use super::LookupContext;
use crate::common::invalid;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

const MAX_RESPONSE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Serialize)]
#[serde(tag = "connector", rename_all = "lowercase")]
pub(crate) enum TcpTarget {
    Jdbc,
    HBase {
        columns: Vec<Option<(String, String)>>,
    },
}

#[derive(Serialize)]
pub(crate) struct TcpLookup {
    #[serde(skip)]
    address: String,
    #[serde(flatten)]
    target: TcpTarget,
    table: String,
    pub(crate) key_indices: Vec<usize>,
    projected_fields: Option<Vec<usize>>,
}

#[derive(Serialize)]
struct Request<'a> {
    #[serde(flatten)]
    lookup: &'a TcpLookup,
    keys: &'a [Vec<FieldValue>],
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Response {
    Rows { rows: Vec<Vec<RowData>> },
    Error { error: String },
}

fn serialization(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

impl TcpLookup {
    pub(crate) fn new(
        address: impl ToString,
        table: impl Into<String>,
        target: TcpTarget,
        context: LookupContext,
    ) -> Result<Self> {
        let address = address.to_string();
        let table = table.into();
        if address.trim().is_empty() || table.trim().is_empty() {
            return Err(invalid("TCP lookup requires an address and table name"));
        }
        Ok(Self {
            address,
            target,
            table,
            key_indices: context.key_indices,
            projected_fields: context.projected_fields,
        })
    }

    pub(crate) async fn fetch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        let mut request =
            serde_json::to_vec(&Request { lookup: self, keys }).map_err(serialization)?;
        request.push(b'\n');
        let mut stream = TcpStream::connect(&self.address).await?;
        stream.write_all(&request).await?;
        let mut response = Vec::new();
        BufReader::new(stream.take(MAX_RESPONSE_BYTES + 1))
            .read_until(b'\n', &mut response)
            .await?;
        if response.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "lookup response exceeds 16 MiB",
            ));
        }
        if response.last() != Some(&b'\n') {
            return Err(RhError::new(
                ErrorCode::Network,
                "incomplete lookup response",
            ));
        }
        match serde_json::from_slice(&response).map_err(serialization)? {
            Response::Rows { rows } => {
                if let Some(fields) = &self.projected_fields {
                    if rows.iter().flatten().any(|row| row.arity() != fields.len()) {
                        return Err(RhError::new(
                            ErrorCode::Serialization,
                            "wrong lookup projection width",
                        ));
                    }
                }
                Ok(rows)
            }
            Response::Error { error } => Err(RhError::new(ErrorCode::Network, error)),
        }
    }
}
