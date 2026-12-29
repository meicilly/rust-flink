use super::message_body::invalid;
use rh_common_error::{Result, RhError};

/// Java MessageType ordinals, encoded as big-endian ints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum MessageType {
    Request = 0,
    RequestResult = 1,
    RequestFailure = 2,
    ServerFailure = 3,
}

impl TryFrom<i32> for MessageType {
    type Error = RhError;

    fn try_from(ordinal: i32) -> Result<Self> {
        match ordinal {
            0 => Ok(Self::Request),
            1 => Ok(Self::RequestResult),
            2 => Ok(Self::RequestFailure),
            3 => Ok(Self::ServerFailure),
            _ => Err(invalid(format!("unknown message type {ordinal}"))),
        }
    }
}
