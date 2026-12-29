//! Hadoop Common `RpcHeader.proto` SASL messages and v9 control IDs.
use super::schema::{enumeration, message, redacted_debug};

/// No SASL exchange follows the IPC preamble.
pub const AUTH_PROTOCOL_NONE: u8 = 0;
/// The signed byte -33 in the v9 IPC preamble.
pub const AUTH_PROTOCOL_SASL: u8 = 0xdf;
/// Control call for both SASL negotiation and wrapped stream records.
pub const SASL_CALL_ID: i32 = -33;
/// Control call carrying the per-connection user and protocol.
pub const CONNECTION_CONTEXT_CALL_ID: i32 = -3;

enumeration! {
    /// Hadoop's `RpcSaslProto.SaslState`.
    pub enum SaslState {
        Success = 0 (SUCCESS),
        Negotiate = 1 (NEGOTIATE),
        Initiate = 2 (INITIATE),
        Challenge = 3 (CHALLENGE),
        Response = 4 (RESPONSE),
        Wrap = 5 (WRAP),
    }
}

message! {
    /// A server offer, echoed without its challenge when selected.
    #[derive(Eq)]
    pub struct SaslAuth {
        /// Hadoop method, such as TOKEN or KERBEROS.
        1 required method: String,
        /// SASL mechanism, empty for SIMPLE.
        2 required mechanism: String,
        /// Service name, possibly empty for DIGEST-MD5.
        3 optional protocol: String,
        /// Server name or default SASL realm.
        4 optional server_id: String,
        /// Optional first mechanism challenge.
        5 optional challenge: Vec<u8>,
    }
}
redacted_debug!(SaslAuth);

message! {
    /// Negotiation and protected record envelope.
    #[derive(Eq)]
    pub struct RpcSaslProto {
        /// Protocol version. An absent field denotes version zero.
        1 optional version: u32,
        /// Negotiation step or protected stream record.
        2 required state: SaslState,
        /// Mechanism message or protected bytes.
        3 optional token: Vec<u8>,
        /// Advertised methods or the single selected method.
        4 repeated auths: SaslAuth,
    }
}
redacted_debug!(RpcSaslProto);

impl RpcSaslProto {
    /// Resolve the proto2 default without losing field presence on re-encoding.
    pub fn version(&self) -> u32 {
        self.version.unwrap_or_default()
    }

    pub(super) fn new(state: SaslState, token: Option<Vec<u8>>) -> Self {
        Self {
            state,
            token,
            ..Self::default()
        }
    }
}
