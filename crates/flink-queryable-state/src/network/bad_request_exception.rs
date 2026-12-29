/// Base exception for errors specific to a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadRequestException(pub(crate) String);

impl BadRequestException {
    pub fn new(server_name: &str, message: &str) -> Self {
        Self(format!("{server_name} : {message}"))
    }
}
