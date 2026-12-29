use flink_core::JobID;
use flink_filesystems::crypto::{hex, sha256};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{fmt, ops::Deref, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlobType {
    Permanent,
    Transient,
}

impl BlobType {
    fn tag(self) -> char {
        match self {
            Self::Permanent => 'p',
            Self::Transient => 't',
        }
    }
}

/// The digest checks the contents independently of the random upload ID.
/// This storage key is distinct from flink_network's 20-byte wire checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlobKey {
    pub blob_type: BlobType,
    pub hash: [u8; 32],
    pub salt: [u8; 16],
}

impl BlobKey {
    pub fn new(blob_type: BlobType, data: &[u8]) -> Self {
        Self {
            blob_type,
            hash: sha256(data),
            salt: *JobID::new().as_bytes(),
        }
    }

    pub fn verify(&self, data: &[u8]) -> Result<()> {
        if sha256(data) != self.hash {
            return Err(RhError::new(
                ErrorCode::Io,
                format!("SHA-256 mismatch for blob {self}"),
            ));
        }
        Ok(())
    }

    /// One filename, `blob_<p|t>_<sha256>-<salt>`. The portable key itself
    /// uses Flink's `<p|t>-<hash>-<salt>` string representation.
    pub fn path_segment(&self) -> String {
        format!(
            "blob_{}_{}-{}",
            self.blob_type.tag(),
            hex(&self.hash),
            hex(&self.salt)
        )
    }

    pub fn from_path_segment(segment: &str) -> Result<Self> {
        let (tag, value) = segment
            .strip_prefix("blob_")
            .and_then(|s| s.split_once('_'))
            .ok_or_else(invalid)?;
        Self::parse_parts(tag, value)
    }

    fn parse_parts(tag: &str, value: &str) -> Result<Self> {
        let blob_type = match tag {
            "p" => BlobType::Permanent,
            "t" => BlobType::Transient,
            _ => return Err(invalid()),
        };
        let (hash, salt) = value.split_once('-').ok_or_else(invalid)?;
        Ok(Self {
            blob_type,
            hash: decode_hex(hash)?,
            salt: decode_hex(salt)?,
        })
    }

    pub(super) fn validate_job(self, job_id: Option<JobID>) -> Result<()> {
        if self.blob_type == BlobType::Permanent && job_id.is_none() {
            return Err(RhError::new(
                ErrorCode::Config,
                "permanent blob needs a job ID",
            ));
        }
        Ok(())
    }
}

fn invalid() -> RhError {
    RhError::new(ErrorCode::Serialization, "invalid blob key")
}

fn decode_hex<const N: usize>(value: &str) -> Result<[u8; N]> {
    if value.len() != N * 2 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    let mut bytes = [0; N];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
    }
    Ok(bytes)
}

impl fmt::Display for BlobKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{}-{}",
            self.blob_type.tag(),
            hex(&self.hash),
            hex(&self.salt)
        )
    }
}

impl FromStr for BlobKey {
    type Err = RhError;
    fn from_str(s: &str) -> Result<Self> {
        let (tag, value) = s.split_once('-').ok_or_else(invalid)?;
        Self::parse_parts(tag, value)
    }
}

impl From<&BlobKey> for BlobKey {
    fn from(key: &BlobKey) -> Self {
        *key
    }
}

macro_rules! typed_key {
    ($name:ident, $kind:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name(BlobKey);

        impl $name {
            pub fn new(data: &[u8]) -> Self {
                Self(BlobKey::new(BlobType::$kind, data))
            }
        }

        impl Deref for $name {
            type Target = BlobKey;
            fn deref(&self) -> &BlobKey {
                &self.0
            }
        }

        impl From<$name> for BlobKey {
            fn from(key: $name) -> Self {
                key.0
            }
        }

        impl From<&$name> for BlobKey {
            fn from(key: &$name) -> Self {
                key.0
            }
        }

        impl TryFrom<BlobKey> for $name {
            type Error = RhError;
            fn try_from(key: BlobKey) -> Result<Self> {
                if key.blob_type != BlobType::$kind {
                    return Err(invalid());
                }
                Ok(Self(key))
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = RhError;
            fn from_str(s: &str) -> Result<Self> {
                BlobKey::from_str(s)?.try_into()
            }
        }
    };
}

typed_key!(PermanentBlobKey, Permanent);
typed_key!(TransientBlobKey, Transient);
