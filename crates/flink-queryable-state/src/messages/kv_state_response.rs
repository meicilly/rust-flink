use crate::network::messages::message_body::{read_last_bytes, write_bytes, MessageBody};
use rh_common_error::Result;

/// Serialized state returned by the state server or proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvStateResponse {
    pub content: Vec<u8>,
}

impl KvStateResponse {
    pub fn new(content: impl Into<Vec<u8>>) -> Self {
        Self {
            content: content.into(),
        }
    }
}

impl MessageBody for KvStateResponse {
    fn write_to(&self, out: &mut Vec<u8>) -> Result<()> {
        write_bytes(out, &self.content)
    }

    fn deserialize(input: &[u8]) -> Result<Self> {
        Ok(Self::new(read_last_bytes(input)?))
    }
}
