/// The state has no entry for the requested key and namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownKeyOrNamespaceException(pub(crate) String);

impl UnknownKeyOrNamespaceException {
    pub fn new(server_name: &str) -> Self {
        Self(format!(
            "{server_name} : No state for the specified key/namespace."
        ))
    }
}
