//! `org.apache.flink.queryablestate.exceptions`

pub mod unknown_key_or_namespace_exception;
pub mod unknown_kv_state_id_exception;
pub mod unknown_kv_state_key_group_location_exception;
pub mod unknown_location_exception;

pub use unknown_key_or_namespace_exception::UnknownKeyOrNamespaceException;
pub use unknown_kv_state_id_exception::UnknownKvStateIdException;
pub use unknown_kv_state_key_group_location_exception::UnknownKvStateKeyGroupLocationException;
pub use unknown_location_exception::UnknownLocationException;

use crate::network::BadRequestException;
use std::fmt;

/// The concrete exception carried by a Java Throwable stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvStateException {
    BadRequest(BadRequestException),
    UnknownKeyOrNamespace(UnknownKeyOrNamespaceException),
    UnknownKvStateId(UnknownKvStateIdException),
    UnknownKvStateKeyGroupLocation(UnknownKvStateKeyGroupLocationException),
    UnknownLocation(UnknownLocationException),
    Unknown { class_name: String },
}

macro_rules! impl_exception {
    ($ty:ident, $variant:ident) => {
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl std::error::Error for $ty {}

        impl From<$ty> for KvStateException {
            fn from(exception: $ty) -> Self {
                Self::$variant(exception)
            }
        }
    };
}

impl_exception!(BadRequestException, BadRequest);
impl_exception!(UnknownKeyOrNamespaceException, UnknownKeyOrNamespace);
impl_exception!(UnknownKvStateIdException, UnknownKvStateId);
impl_exception!(
    UnknownKvStateKeyGroupLocationException,
    UnknownKvStateKeyGroupLocation
);
impl_exception!(UnknownLocationException, UnknownLocation);

impl fmt::Display for KvStateException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadRequest(e) => e.fmt(f),
            Self::UnknownKeyOrNamespace(e) => e.fmt(f),
            Self::UnknownKvStateId(e) => e.fmt(f),
            Self::UnknownKvStateKeyGroupLocation(e) => e.fmt(f),
            Self::UnknownLocation(e) => e.fmt(f),
            Self::Unknown { class_name } => write!(f, "remote Java exception {class_name}"),
        }
    }
}

impl std::error::Error for KvStateException {}
