/// The proxy cannot locate the requested state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownLocationException(pub(crate) String);

impl UnknownLocationException {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}
