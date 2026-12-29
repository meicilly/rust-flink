use crate::messages::KvStateID;

/// The specified state instance is not registered on this server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownKvStateIdException(pub(crate) String);

impl UnknownKvStateIdException {
    pub fn new(server_name: &str, kv_state_id: KvStateID) -> Self {
        Self(format!(
            "{server_name} : No registered state with ID {kv_state_id}."
        ))
    }
}
