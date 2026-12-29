use super::KvStateID;
use crate::network::messages::message_body::{
    read_array, read_last_bytes, write_bytes, MessageBody,
};
use rh_common_error::Result;

/// A proxy lookup addressed to a registered state instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvStateInternalRequest {
    pub kv_state_id: KvStateID,
    pub serialized_key_and_namespace: Vec<u8>,
}

impl KvStateInternalRequest {
    pub fn new(kv_state_id: KvStateID, serialized_key_and_namespace: impl Into<Vec<u8>>) -> Self {
        Self {
            kv_state_id,
            serialized_key_and_namespace: serialized_key_and_namespace.into(),
        }
    }
}

impl MessageBody for KvStateInternalRequest {
    fn write_to(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(self.kv_state_id.as_bytes());
        write_bytes(out, &self.serialized_key_and_namespace)
    }

    fn deserialize(mut input: &[u8]) -> Result<Self> {
        let id = KvStateID::from_bytes(read_array(&mut input)?);
        Ok(Self::new(id, read_last_bytes(input)?))
    }
}
