use super::runtime::OperatorIDGenerator;
use flink_core::OperatorID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fmt,
    hash::{Hash, Hasher},
};

/// A UID and its corresponding 32-digit hash identify the same operator.
/// The original UID, when available, is retained for diagnostics.
#[derive(Clone, Debug, Eq)]
pub struct OperatorIdentifier {
    uid: Option<String>,
    operator_id: OperatorID,
}

impl OperatorIdentifier {
    pub fn for_uid(uid: impl Into<String>) -> Self {
        let uid = uid.into();
        Self {
            operator_id: OperatorIDGenerator::from_uid(&uid),
            uid: Some(uid),
        }
    }

    pub fn for_uid_hash(uid_hash: impl AsRef<str>) -> Result<Self> {
        let hash = uid_hash.as_ref();
        let invalid = || {
            RhError::new(
                ErrorCode::Config,
                "expected a 32-digit hexadecimal UID hash",
            )
        };
        if hash.len() != 32 {
            return Err(invalid());
        }
        Ok(Self {
            uid: None,
            operator_id: hash.parse().map_err(|_| invalid())?,
        })
    }

    pub fn get_uid(&self) -> Option<&str> {
        self.uid.as_deref()
    }

    pub fn get_operator_id(&self) -> OperatorID {
        self.operator_id
    }
}

impl PartialEq for OperatorIdentifier {
    fn eq(&self, other: &Self) -> bool {
        self.operator_id == other.operator_id
    }
}

impl Hash for OperatorIdentifier {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.operator_id.hash(state);
    }
}

impl fmt::Display for OperatorIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.uid {
            Some(uid) => write!(f, "{uid}({})", self.operator_id),
            None => self.operator_id.fmt(f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn uid_and_hash_share_identity_but_keep_distinct_diagnostics() -> Result<()> {
        let uid = OperatorIdentifier::for_uid("uid");
        let hex = "0e1febe90327d1cea326114660ec1de8";
        let hash = OperatorIdentifier::for_uid_hash(hex.to_uppercase())?;
        assert_eq!(uid.get_uid(), Some("uid"));
        assert_eq!(hash.get_uid(), None);
        assert_eq!(uid.to_string(), format!("uid({hex})"));
        assert_eq!(hash.to_string(), hex);
        assert_eq!(uid, OperatorIdentifier::for_uid("uid"));
        assert_ne!(hash, OperatorIdentifier::for_uid(hex));
        assert!(HashSet::from([uid]).contains(&hash));
        Ok(())
    }

    #[test]
    fn invalid_uid_hashes_are_rejected() {
        for invalid in [
            "",
            "abc",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            "00000000-0000-0000-0000-000000000000",
        ] {
            assert!(OperatorIdentifier::for_uid_hash(invalid).is_err());
        }
    }
}
