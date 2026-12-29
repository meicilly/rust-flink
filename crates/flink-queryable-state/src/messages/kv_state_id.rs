use std::fmt;
use uuid::Uuid;

/// Flink AbstractID byte order, the lower long followed by the upper long.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KvStateID(Uuid);

impl KvStateID {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn from_parts(lower: u64, upper: u64) -> Self {
        Self(Uuid::from_u64_pair(lower, upper))
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }
}

impl Default for KvStateID {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for KvStateID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.simple().fmt(f)
    }
}
