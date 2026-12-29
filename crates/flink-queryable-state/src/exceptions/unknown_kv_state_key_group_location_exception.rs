/// The location information does not cover the requested key group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownKvStateKeyGroupLocationException(pub(crate) String);

impl UnknownKvStateKeyGroupLocationException {
    pub fn new(server_name: &str) -> Self {
        Self(format!("{server_name} : Unknown key-group location."))
    }
}
