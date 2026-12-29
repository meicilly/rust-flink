use flink_core::TypeSerializer;
use rh_common_error::{ErrorCode, Result, RhError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VoidNamespace;

/// By default a void namespace adds no bytes after the key separator.
/// Flink 2.0's Java implementation reports length zero but writes a padding
/// byte to make stream progress. Use `JAVA` for peers requiring that byte.
#[derive(Debug, Default, Clone, Copy)]
pub struct VoidNamespaceSerializer {
    padded: bool,
}

impl VoidNamespaceSerializer {
    pub const EMPTY: Self = Self { padded: false };
    pub const JAVA: Self = Self { padded: true };
}

impl TypeSerializer<VoidNamespace> for VoidNamespaceSerializer {
    fn fixed_length(&self) -> Option<usize> {
        Some(usize::from(self.padded))
    }

    fn serialize(&self, _: &VoidNamespace, out: &mut Vec<u8>) -> Result<()> {
        if self.padded {
            out.push(0);
        }
        Ok(())
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<VoidNamespace> {
        if self.padded {
            let (_, rest) = input.split_first().ok_or_else(|| {
                RhError::new(ErrorCode::Serialization, "missing void namespace byte")
            })?;
            *input = rest;
        }
        Ok(VoidNamespace)
    }
}
