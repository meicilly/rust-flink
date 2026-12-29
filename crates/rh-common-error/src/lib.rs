//! Shared failure categories used at component boundaries.
use std::io;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    Network,
    Rpc,
    State,
    Checkpoint,
    Serialization,
    Io,
    Fencing,
    Backpressure,
    Cancelled,
    Config,
    Internal,
}

#[derive(Debug, Error)]
#[error("{code:?}: {message}")]
pub struct RhError {
    pub code: ErrorCode,
    pub message: String,
    #[source]
    source: Option<io::Error>,
}

impl RhError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            source: None,
        }
    }

    pub fn code(&self) -> ErrorCode {
        self.code
    }
}

impl From<io::Error> for RhError {
    fn from(error: io::Error) -> Self {
        Self {
            code: ErrorCode::Io,
            message: error.to_string(),
            source: Some(error),
        }
    }
}

pub type Result<T> = std::result::Result<T, RhError>;
