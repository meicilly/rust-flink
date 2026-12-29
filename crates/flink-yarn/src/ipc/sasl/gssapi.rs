//! GSS-API context establishment and RFC 4752 security-layer selection.
use super::{auth_error, equal, layer::DigestContext, SaslQop, SaslSecurityLayer};
use crate::{
    config_error,
    ipc::{schema::redacted_debug, SaslAuth},
    nonempty, state_error,
};
use rh_common_error::Result;
use std::sync::Arc;

/// An initiator credential source. Never send a keytab or ticket cache to a peer.
#[derive(Clone)]
pub enum KerberosCredential {
    /// Local Kerberos client keytab path.
    Keytab(String),
    /// GSSAPI credential cache name, e.g. FILE:/run/user/1000/krb5cc.
    TicketCache(String),
    /// An already constructed, opaque initial GSS context token for a token
    /// provider. This must never be a keytab, cache file or secret session key.
    Ticket(Vec<u8>),
}
redacted_debug!(KerberosCredential);

/// Pinned principal names, credentials and per-connection GSS context factory.
#[derive(Clone)]
pub struct KerberosConfig {
    /// Client principal, with or without the configured realm.
    pub principal: String,
    /// Kerberos realm used to qualify names.
    pub realm: String,
    /// Expected service/host or service/host@REALM. Checked before sending a token.
    pub service_principal: String,
    /// Local client credentials or a precomputed initiator token.
    pub credential: KerberosCredential,
    /// Provider used independently on every new connection.
    pub provider: Arc<dyn GssapiContextProvider>,
}
redacted_debug!(KerberosConfig);

impl KerberosConfig {
    pub(super) fn validate(&self) -> Result<()> {
        nonempty("Kerberos realm", &self.realm)?;
        nonempty("Kerberos principal", &self.principal)?;
        nonempty("Kerberos service principal", &self.service_principal)?;
        for name in [&self.principal, &self.service_principal] {
            if name
                .split_once('@')
                .is_some_and(|(local, realm)| local.is_empty() || realm != self.realm)
            {
                return Err(config_error("inconsistent Kerberos principal and realm"));
            }
        }
        if self.realm.contains(['/', '@'])
            || !self
                .service_name()
                .split_once('/')
                .is_some_and(|(s, h)| !s.is_empty() && !h.is_empty() && !h.contains('/'))
        {
            return Err(config_error("invalid Kerberos realm or service principal"));
        }
        match &self.credential {
            KerberosCredential::Keytab(path) => nonempty("Kerberos keytab", path),
            KerberosCredential::TicketCache(name) => nonempty("Kerberos ticket cache", name),
            KerberosCredential::Ticket(bytes) if bytes.is_empty() => {
                Err(config_error("empty Kerberos context token"))
            }
            _ => Ok(()),
        }
    }

    fn service_name(&self) -> &str {
        self.service_principal.split('@').next().unwrap_or_default()
    }
}

/// Factory for RFC 2743 initiator contexts. Creation and context establishment
/// run on Tokio's blocking pool so the IPC handshake deadline remains active.
pub trait GssapiContextProvider: Send + Sync {
    /// Acquire local credentials for the pinned service and create a new context.
    fn create(&self, config: &KerberosConfig) -> Result<Box<dyn GssapiContext>>;
}

/// Output of a GSS_Init_sec_context call.
pub struct GssapiStep {
    /// Opaque output token, possibly empty on the final step.
    pub token: Vec<u8>,
    /// True only after the acceptor has been authenticated and integrity is available.
    pub complete: bool,
}

/// Connection-owned GSS-API mechanism. Implementations must authenticate the
/// acceptor, enforce message ordering and reject invalid or downgraded records.
pub trait GssapiContext: Send {
    /// Start with empty input, then process successive server tokens.
    fn step(&mut self, input: &[u8]) -> Result<GssapiStep>;
    /// Whether the established context supports confidentiality.
    fn confidentiality_available(&self) -> bool;
    /// Return the largest plaintext fitting in a token of the given size.
    fn wrap_size_limit(&mut self, confidential: bool, max_token: usize) -> Result<usize>;
    /// GSS_Wrap with default QOP. Honor the requested confidentiality flag.
    fn wrap(&mut self, data: &[u8], confidential: bool) -> Result<Vec<u8>>;
    /// GSS_Unwrap, checking integrity, sequence and the confidentiality flag.
    fn unwrap(&mut self, token: &[u8], confidential: bool) -> Result<Vec<u8>>;
}

/// Deterministic provider for protocol fixtures with precomputed context tokens.
/// Pins the acceptor token and uses RFC 2831 records under the supplied test
/// session key. Use a Kerberos GSS implementation for a live KDC and Java peer.
pub struct TokenGssapiProvider {
    acceptor_token: Vec<u8>,
    session_key: [u8; 16],
}
redacted_debug!(TokenGssapiProvider);

impl TokenGssapiProvider {
    /// Pair the expected acceptor token with an independent, per-session test key.
    pub fn new(acceptor_token: Vec<u8>, session_key: [u8; 16]) -> Self {
        Self {
            acceptor_token,
            session_key,
        }
    }
}

impl GssapiContextProvider for TokenGssapiProvider {
    fn create(&self, config: &KerberosConfig) -> Result<Box<dyn GssapiContext>> {
        let KerberosCredential::Ticket(initial) = &config.credential else {
            return Err(config_error(
                "token GSSAPI provider requires a precomputed context token",
            ));
        };
        if self.acceptor_token.is_empty() || initial.is_empty() {
            return Err(config_error("empty GSSAPI context token"));
        }
        Ok(Box::new(TokenContext {
            initial: Some(initial.clone()),
            acceptor: self.acceptor_token.clone(),
            records: DigestContext::new(self.session_key, true),
        }))
    }
}

struct TokenContext {
    initial: Option<Vec<u8>>,
    acceptor: Vec<u8>,
    records: DigestContext,
}

impl GssapiContext for TokenContext {
    fn step(&mut self, input: &[u8]) -> Result<GssapiStep> {
        if let Some(token) = self.initial.take() {
            if !input.is_empty() {
                return Err(auth_error("unexpected initial GSSAPI challenge"));
            }
            return Ok(GssapiStep {
                token,
                complete: false,
            });
        }
        if !equal(input, &self.acceptor) {
            return Err(auth_error("invalid GSSAPI acceptor token"));
        }
        Ok(GssapiStep {
            token: Vec::new(),
            complete: true,
        })
    }

    fn confidentiality_available(&self) -> bool {
        true
    }

    fn wrap_size_limit(&mut self, _: bool, max_token: usize) -> Result<usize> {
        Ok(max_token.saturating_sub(16))
    }

    fn wrap(&mut self, data: &[u8], confidential: bool) -> Result<Vec<u8>> {
        self.records.wrap(data, confidential)
    }

    fn unwrap(&mut self, token: &[u8], confidential: bool) -> Result<Vec<u8>> {
        self.records.unwrap(token, confidential)
    }
}

impl SaslQop {
    fn mask(self) -> u8 {
        match self {
            Self::Auth => 1,
            Self::AuthInt => 2,
            Self::AuthConf => 4,
        }
    }
}

pub(super) struct GssapiClient<'a> {
    context: Option<Box<dyn GssapiContext>>,
    qops: &'a [SaslQop],
    complete: bool,
    selected: Option<(SaslQop, usize)>,
}

impl<'a> GssapiClient<'a> {
    pub(super) async fn new(
        config: &KerberosConfig,
        offer: &SaslAuth,
        qops: &'a [SaslQop],
    ) -> Result<Self> {
        let (service, host) = config
            .service_name()
            .split_once('/')
            .ok_or_else(|| config_error("invalid Kerberos service"))?;
        if offer.protocol.as_deref() != Some(service) || offer.server_id.as_deref() != Some(host) {
            return Err(auth_error("unexpected Kerberos server principal"));
        }
        let config = config.clone();
        let context = tokio::task::spawn_blocking(move || config.provider.create(&config))
            .await
            .map_err(|_| state_error("GSSAPI provider stopped"))??;
        Ok(Self {
            context: Some(context),
            qops,
            complete: false,
            selected: None,
        })
    }

    pub(super) async fn challenge(&mut self, token: &[u8]) -> Result<Vec<u8>> {
        if self.selected.is_some() {
            return Err(auth_error(
                "unexpected challenge after GSSAPI layer selection",
            ));
        }
        if !self.complete {
            let mut ctx = self.context.take().unwrap();
            let input = token.to_vec();
            let (ctx, result) = tokio::task::spawn_blocking(move || {
                let result = ctx.step(&input);
                (ctx, result)
            })
            .await
            .map_err(|_| state_error("GSSAPI context stopped"))?;
            self.context = Some(ctx);
            let step = result?;
            self.complete = step.complete;
            return Ok(step.token);
        }

        // RFC 4752 section 3.1. The four-byte offer and choice are signed
        // even when the application eventually chooses no security layer.
        let ctx = self.context.as_mut().unwrap();
        let offer = ctx.unwrap(token, false)?;
        let [mask, a, b, c] = offer[..] else {
            return Err(auth_error("invalid GSSAPI security layer offer"));
        };
        let limit = u32::from_be_bytes([0, a, b, c]) as usize;
        if (mask & 6 == 0) != (limit == 0) {
            return Err(auth_error("invalid GSSAPI maximum buffer"));
        }
        let qop = SaslQop::select(self.qops, |q| {
            mask & q.mask() != 0 && (q != SaslQop::AuthConf || ctx.confidentiality_available())
        })?;
        let (size, receive_limit) = if qop == SaslQop::Auth {
            (usize::MAX, 0)
        } else {
            let size = ctx.wrap_size_limit(qop == SaslQop::AuthConf, limit)?;
            if size == 0 || size > limit {
                return Err(auth_error("invalid GSSAPI wrap size"));
            }
            (size, 65536)
        };
        self.selected = Some((qop, size));
        let selection = (u32::from(qop.mask()) << 24) | receive_limit;
        ctx.wrap(&selection.to_be_bytes(), false)
    }

    pub(super) fn finish(self, token: Option<&[u8]>) -> Result<SaslSecurityLayer> {
        if token.is_some_and(|t| !t.is_empty()) {
            return Err(auth_error("unexpected final GSSAPI token"));
        }
        let (qop, size) = self
            .selected
            .ok_or_else(|| auth_error("premature GSSAPI success"))?;
        Ok(SaslSecurityLayer::gssapi(qop, self.context.unwrap(), size))
    }
}
