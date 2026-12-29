use crate::network::messages::message_body::{
    invalid, read_array, read_bytes, read_last_bytes, write_bytes, MessageBody,
};
use bytes::BufMut;
use flink_core::JobID;
use rh_common_error::Result;

/// A point lookup sent by a client to the proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvStateRequest {
    pub job_id: JobID,
    pub state_name: String,
    pub key_hash_code: i32,
    pub serialized_key_and_namespace: Vec<u8>,
}

impl KvStateRequest {
    pub fn new(
        job_id: JobID,
        state_name: impl Into<String>,
        key_hash_code: i32,
        serialized_key_and_namespace: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            job_id,
            state_name: state_name.into(),
            key_hash_code,
            serialized_key_and_namespace: serialized_key_and_namespace.into(),
        }
    }
}

impl MessageBody for KvStateRequest {
    fn write_to(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(self.job_id.as_bytes());
        write_bytes(out, self.state_name.as_bytes())?;
        out.put_i32(self.key_hash_code);
        write_bytes(out, &self.serialized_key_and_namespace)
    }

    fn deserialize(mut input: &[u8]) -> Result<Self> {
        let job_id = JobID::from_bytes(read_array(&mut input)?);
        let name = std::str::from_utf8(read_bytes(&mut input)?)
            .map_err(|_| invalid("invalid UTF-8 state name"))?;
        let key_hash_code = i32::from_be_bytes(read_array(&mut input)?);
        Ok(Self::new(
            job_id,
            name,
            key_hash_code,
            read_last_bytes(input)?,
        ))
    }
}
