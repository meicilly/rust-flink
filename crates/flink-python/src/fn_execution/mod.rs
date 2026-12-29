//! Typed calls to the Python aggregate operation. Data frames keep the same
//! transform ID and bundle lifecycle as scalar and table functions. Their
//! payload is a record batch of operation name, opaque key and arguments.
//! Updates emit nothing. A checkpoint can span multiple bounded data frames
//! before the usual ack. The worker commits a restore only after its last part.

use crate::{
    decode_row_batch, encode_record_batch, invalid, PythonFunctionRunner, PythonWorkerTransport,
};
use flink_table_common::{FieldValue, RowData};
use rh_common_error::Result;

pub(crate) fn aggregate_request(
    operation: &str,
    key: &[u8],
    args: impl IntoIterator<Item = Vec<u8>>,
) -> Result<Vec<u8>> {
    let mut records = vec![operation.as_bytes().to_vec(), key.to_vec()];
    records.extend(args);
    encode_record_batch(&records)
}

impl<T: PythonWorkerTransport> PythonFunctionRunner<T> {
    async fn update(
        &mut self,
        operation: &str,
        key: &[u8],
        args: impl IntoIterator<Item = Vec<u8>>,
    ) -> Result<()> {
        let request = aggregate_request(operation, key, args)?;
        if !self.aggregate_call(request).await?.is_empty() {
            return Err(invalid(format!("unexpected {operation} output")));
        }
        Ok(())
    }

    async fn read_state(&mut self, operation: &str, key: &[u8]) -> Result<Vec<u8>> {
        let request = aggregate_request(operation, key, [])?;
        let mut outputs = self.aggregate_call(request).await?;
        if outputs.len() > 1 && operation != "get_value" {
            return Ok(outputs.concat());
        }
        if outputs.len() != 1 {
            return Err(invalid(format!("expected one {operation} output")));
        }
        Ok(outputs.remove(0))
    }

    /// Initialize a key once. Updates and reads also initialize missing keys.
    pub async fn create_accumulator(&mut self, key: impl AsRef<[u8]>) -> Result<()> {
        self.update("create_accumulator", key.as_ref(), []).await
    }

    /// Insert and UpdateAfter call accumulate. UpdateBefore and Delete retract.
    pub async fn process_keyed_row(&mut self, key: impl AsRef<[u8]>, row: &RowData) -> Result<()> {
        self.process_keyed_rows(key, std::slice::from_ref(row))
            .await
    }

    pub async fn process_keyed_rows(
        &mut self,
        key: impl AsRef<[u8]>,
        rows: &[RowData],
    ) -> Result<()> {
        self.require_aggregate()?;
        self.send_rows(Some(key.as_ref()), rows).await
    }

    /// Materialize the result without removing the accumulator.
    pub async fn get_value(&mut self, key: impl AsRef<[u8]>) -> Result<FieldValue> {
        let result = self.read_state("get_value", key.as_ref()).await?;
        let mut rows = decode_row_batch(&result)?;
        if rows.len() != 1 || rows[0].arity() != 1 {
            return Err(invalid("expected one aggregate value"));
        }
        Ok(rows[0].fields.remove(0))
    }

    /// Return a versioned JSON byte snapshot for use as a merge operand.
    pub async fn snapshot_accumulator(&mut self, key: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.read_state("snapshot_accumulator", key.as_ref()).await
    }

    /// Replace a single key without invoking merge or disturbing other keys.
    pub async fn restore_accumulator(
        &mut self,
        key: impl AsRef<[u8]>,
        snapshot: &[u8],
    ) -> Result<()> {
        self.update("restore_accumulator", key.as_ref(), [snapshot.to_vec()])
            .await
    }

    /// Merge independent partition or window snapshots into the current key.
    pub async fn merge(&mut self, key: impl AsRef<[u8]>, other_accs: &[Vec<u8>]) -> Result<()> {
        self.update("merge", key.as_ref(), other_accs.iter().cloned())
            .await
    }

    /// Snapshot all keys in byte order. The JSON bytes include the function
    /// signature and preserve binary values, tuples and non-string map keys.
    pub async fn snapshot_state(&mut self) -> Result<Vec<u8>> {
        self.read_state("snapshot_state", &[]).await
    }

    /// Replace all keys from a compatible checkpoint, including an empty one.
    pub async fn restore_state(&mut self, snapshot: &[u8]) -> Result<()> {
        self.update("restore_state", &[], [snapshot.to_vec()]).await
    }
}
