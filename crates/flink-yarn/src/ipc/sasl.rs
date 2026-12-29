//! Hadoop v9 SASL authentication. SIMPLE is the default. Enabling a protected
//! QOP never permits a downgrade to SIMPLE unless auth is also explicitly
//! acceptable and fallback has been enabled.
//!
//! ```
//! use flink_yarn::{HadoopCredentials, HrpcAuthConfig, HrpcConfig, SaslQop};
//! # fn configure(hdts: &[u8]) -> rh_common_error::Result<()> {
//! let credentials = HadoopCredentials::read_token_storage(hdts)?;
//! let auth = HrpcAuthConfig::from_credentials(&credentials, "amrm", SaslQop::AuthInt)?;
//! let rpc = HrpcConfig::simple("flink").with_auth(auth);
//! # let _ = rpc;
//! # Ok(()) }
//! ```
mod digest;
mod gssapi;
mod layer;
#[cfg(test)]
mod loopback;
mod md5;
#[cfg(target_os = "linux")]
mod system_gssapi;
#[cfg(test)]
mod tests;

pub use gssapi::{
    GssapiContext, GssapiContextProvider, GssapiStep, KerberosConfig, KerberosCredential,
    TokenGssapiProvider,
};
pub use layer::SaslSecurityLayer;
#[cfg(target_os = "linux")]
pub use system_gssapi::SystemGssapiProvider;

use super::{
    hrpc_client::{read_sasl, send_sasl},
    RpcSaslProto, SaslState, TokenProto,
};
use crate::{config_error, state_error, HadoopCredentials};
use digest::DigestClient;
use gssapi::GssapiClient;
use rh_common_error::{ErrorCode, Result, RhError};
use tokio::net::TcpStream;

fn auth_error(message: &'static str) -> RhError {
    RhError::new(ErrorCode::Rpc, message)
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    crate::crypto_provider()
        .secure_random
        .fill(&mut bytes)
        .map_err(|_| state_error("cannot generate SASL nonce"))?;
    Ok(bytes)
}

// Compare all bytes of fixed-size proofs, independent of the first mismatch.
fn equal(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .fold(0u8, |diff, (a, b)| diff | std::hint::black_box(a ^ b))
            == 0
}

/// SASL quality of protection, in order of increasing protection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
pub enum SaslQop {
    /// Authenticate the connection, then use ordinary IPC framing.
    #[default]
    Auth,
    /// Authenticate each subsequent record, including its sequence number.
    AuthInt,
    /// Encrypt and authenticate each subsequent record.
    AuthConf,
}

impl SaslQop {
    /// SASL wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::AuthInt => "auth-int",
            Self::AuthConf => "auth-conf",
        }
    }

    /// Choose the first client preference advertised by the peer. Accepts a
    /// list of names or a single DIGEST-MD5 qop directive.
    pub fn negotiate(preferences: &[Self], advertised: &str) -> Result<Self> {
        let list = advertised.trim();
        let list = list.strip_prefix("qop=").unwrap_or(list).trim();
        let list = list
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(list);
        Self::select(preferences, |q| q.offered(list))
    }

    fn offered(self, list: &str) -> bool {
        list.split(',')
            .any(|s| s.trim().eq_ignore_ascii_case(self.as_str()))
    }

    fn select(preferences: &[Self], allowed: impl Fn(Self) -> bool) -> Result<Self> {
        preferences
            .iter()
            .copied()
            .find(|&q| allowed(q))
            .ok_or_else(|| auth_error("no compatible SASL QOP"))
    }
}

/// Credentials used by the native Hadoop IPC transport.
#[derive(Clone, Debug, Default)]
pub enum SaslAuthConfig {
    /// Direct SIMPLE, with no SASL negotiation.
    #[default]
    Simple,
    /// DIGEST-MD5 using a decoded Hadoop token.
    Token(TokenProto),
    /// GSSAPI with a fresh context per connection.
    Kerberos(KerberosConfig),
}

/// Authentication and QOP policy for a native Hadoop connection.
#[derive(Clone, Debug)]
pub struct HrpcAuthConfig {
    /// Preferred authentication mechanism and credentials.
    pub mechanism: SaslAuthConfig,
    /// Acceptable QOPs, most preferred first.
    pub qops: Vec<SaslQop>,
    /// Allow a SIMPLE-only server when auth is an acceptable QOP.
    pub allow_simple_fallback: bool,
}

impl Default for HrpcAuthConfig {
    fn default() -> Self {
        Self {
            mechanism: SaslAuthConfig::Simple,
            qops: vec![SaslQop::Auth],
            allow_simple_fallback: false,
        }
    }
}

impl HrpcAuthConfig {
    /// Require the specified QOP with a Hadoop token.
    pub fn token(token: TokenProto, qop: SaslQop) -> Self {
        Self {
            mechanism: SaslAuthConfig::Token(token),
            qops: vec![qop],
            allow_simple_fallback: false,
        }
    }

    /// Select an HDTS token by its exact alias, without exposing it in errors.
    pub fn from_credentials(
        credentials: &HadoopCredentials,
        alias: &str,
        qop: SaslQop,
    ) -> Result<Self> {
        let token = credentials
            .get_token(alias)
            .ok_or_else(|| config_error("missing Hadoop SASL token"))?;
        Ok(Self::token(token.clone(), qop))
    }

    /// Require the specified QOP with Kerberos.
    pub fn kerberos(config: KerberosConfig, qop: SaslQop) -> Self {
        Self {
            mechanism: SaslAuthConfig::Kerberos(config),
            qops: vec![qop],
            allow_simple_fallback: false,
        }
    }

    /// Replace the required QOP with a preference-ordered allowlist.
    pub fn with_qops(mut self, qops: impl IntoIterator<Item = SaslQop>) -> Self {
        self.qops = qops.into_iter().collect();
        self
    }

    /// Opt into unauthenticated fallback for servers that only support SIMPLE.
    pub fn with_simple_fallback(mut self, allow: bool) -> Self {
        self.allow_simple_fallback = allow;
        self
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.qops.is_empty() {
            return Err(config_error("empty Hadoop SASL QOP list"));
        }
        match &self.mechanism {
            SaslAuthConfig::Simple if !self.qops.contains(&SaslQop::Auth) => {
                Err(config_error("SIMPLE cannot provide SASL protection"))
            }
            SaslAuthConfig::Token(token)
                if token.identifier.is_empty() || token.password.is_empty() =>
            {
                Err(config_error(
                    "empty Hadoop SASL token identifier or password",
                ))
            }
            SaslAuthConfig::Kerberos(config) => config.validate(),
            _ => Ok(()),
        }
    }

    fn fallback(&self) -> Result<()> {
        if self.allow_simple_fallback && self.qops.contains(&SaslQop::Auth) {
            Ok(())
        } else {
            Err(auth_error("Hadoop SIMPLE fallback denied"))
        }
    }
}

enum Exchange<'a> {
    Digest(DigestClient<'a>),
    Gssapi(GssapiClient<'a>),
}

impl Exchange<'_> {
    async fn challenge(&mut self, input: &[u8]) -> Result<Vec<u8>> {
        match self {
            Self::Digest(client) => client.challenge(input),
            Self::Gssapi(client) => client.challenge(input).await,
        }
    }

    fn finish(self, token: Option<&[u8]>) -> Result<SaslSecurityLayer> {
        match self {
            Self::Digest(client) => client.finish(token),
            Self::Gssapi(client) => client.finish(token),
        }
    }
}

/// None denotes SIMPLE fallback. QOP auth still returns an authenticated layer.
pub(super) async fn negotiate(
    stream: &mut TcpStream,
    config: &HrpcAuthConfig,
) -> Result<Option<SaslSecurityLayer>> {
    send_sasl(stream, RpcSaslProto::new(SaslState::Negotiate, None)).await?;
    let mut offer = read_sasl(stream).await?;
    if offer.state == SaslState::Success && offer.token.is_none() && offer.auths.is_empty() {
        config.fallback()?;
        return Ok(None);
    }
    if offer.state != SaslState::Negotiate || offer.token.is_some() {
        return Err(auth_error("expected SASL negotiation offer"));
    }
    let (method, mechanism) = match config.mechanism {
        SaslAuthConfig::Token(_) => ("TOKEN", "DIGEST-MD5"),
        SaslAuthConfig::Kerberos(_) => ("KERBEROS", "GSSAPI"),
        SaslAuthConfig::Simple => return Err(config_error("unexpected SIMPLE negotiation")),
    };
    let mut initiate = RpcSaslProto::new(SaslState::Initiate, None);
    let Some(index) = offer
        .auths
        .iter()
        .position(|a| a.method == method && a.mechanism == mechanism)
    else {
        let simple = offer
            .auths
            .into_iter()
            .find(|a| a.method == "SIMPLE" && a.mechanism.is_empty() && a.challenge.is_none())
            .ok_or_else(|| auth_error("no compatible Hadoop SASL mechanism"))?;
        config.fallback()?;
        initiate.auths.push(simple);
        // Hadoop switches protocols immediately, without a SUCCESS ack.
        send_sasl(stream, initiate).await?;
        return Ok(None);
    };
    let mut selected = offer.auths.swap_remove(index);
    let initial = selected.challenge.take();
    let mut exchange = match &config.mechanism {
        SaslAuthConfig::Token(token) => {
            Exchange::Digest(DigestClient::new(&selected, token, &config.qops)?)
        }
        SaslAuthConfig::Kerberos(kerberos) => {
            Exchange::Gssapi(GssapiClient::new(kerberos, &selected, &config.qops).await?)
        }
        SaslAuthConfig::Simple => unreachable!(),
    };
    initiate.token = Some(match initial {
        None if matches!(exchange, Exchange::Digest(_)) => Vec::new(),
        _ => {
            exchange
                .challenge(initial.as_deref().unwrap_or_default())
                .await?
        }
    });
    initiate.auths.push(selected);
    send_sasl(stream, initiate).await?;
    for _ in 0..32 {
        let message = read_sasl(stream).await?;
        if !message.auths.is_empty() {
            return Err(auth_error("unexpected SASL method list"));
        }
        match message.state {
            SaslState::Challenge => {
                let token = message
                    .token
                    .ok_or_else(|| auth_error("missing SASL challenge"))?;
                let response = exchange.challenge(&token).await?;
                send_sasl(
                    stream,
                    RpcSaslProto::new(SaslState::Response, Some(response)),
                )
                .await?;
            }
            SaslState::Success => return exchange.finish(message.token.as_deref()).map(Some),
            _ => return Err(auth_error("unexpected SASL handshake state")),
        }
    }
    Err(auth_error("too many SASL challenge rounds"))
}
