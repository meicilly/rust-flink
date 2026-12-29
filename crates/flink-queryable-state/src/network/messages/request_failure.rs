use super::JavaThrowable;

/// A protocol failure associated with one outstanding request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFailure {
    pub request_id: i64,
    pub cause: JavaThrowable,
}

impl RequestFailure {
    pub fn new(request_id: i64, cause: JavaThrowable) -> Self {
        Self { request_id, cause }
    }
}
