//! Local, multi-step GSSAPI provider. The signed negotiation and confidential
//! traffic use distinct fixture keys so the peer needs only public record APIs.
use super::{mechanism, Peer};
use flink_yarn::ipc::*;
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

const SIGNING: [u8; 16] = [0x47; 16];
const SEALING: [u8; 16] = [0x51; 16];
const INITIAL: &[u8] = b"test-initiator";
const ACCEPTOR: &[u8] = b"test-acceptor";

/// Pin the service and enable or disable confidentiality in the loopback provider.
pub fn kerberos(qop: SaslQop, confidential: bool) -> HrpcAuthConfig {
    HrpcAuthConfig::kerberos(
        KerberosConfig {
            principal: "flink@EXAMPLE.TEST".into(),
            realm: "EXAMPLE.TEST".into(),
            service_principal: "yarn/rm.test@EXAMPLE.TEST".into(),
            credential: KerberosCredential::Ticket(INITIAL.to_vec()),
            provider: Arc::new(LoopbackProvider { confidential }),
        },
        qop,
    )
}

struct LoopbackProvider {
    confidential: bool,
}

impl GssapiContextProvider for LoopbackProvider {
    fn create(&self, config: &KerberosConfig) -> Result<Box<dyn GssapiContext>> {
        let provider = TokenGssapiProvider::new(ACCEPTOR.to_vec(), SIGNING);
        Ok(Box::new(Context {
            signed: provider.create(config)?,
            sealed: self
                .confidential
                .then(|| SaslSecurityLayer::digest_client(SaslQop::AuthConf, SEALING)),
            round: 0,
        }))
    }
}

struct Context {
    signed: Box<dyn GssapiContext>,
    sealed: Option<SaslSecurityLayer>,
    round: usize,
}

impl GssapiContext for Context {
    fn step(&mut self, input: &[u8]) -> Result<GssapiStep> {
        self.round += 1;
        match self.round {
            1 | 3 => self.signed.step(input),
            2 if input == b"continue" => Ok(GssapiStep {
                token: b"continuation".to_vec(),
                complete: false,
            }),
            _ => Err(RhError::new(ErrorCode::Rpc, "unexpected GSSAPI round")),
        }
    }

    fn confidentiality_available(&self) -> bool {
        self.sealed.is_some()
    }

    fn wrap_size_limit(&mut self, confidential: bool, max_token: usize) -> Result<usize> {
        self.signed.wrap_size_limit(confidential, max_token)
    }

    fn wrap(&mut self, data: &[u8], confidential: bool) -> Result<Vec<u8>> {
        if confidential {
            self.sealed.as_mut().unwrap().wrap(data)
        } else {
            self.signed.wrap(data, false)
        }
    }

    fn unwrap(&mut self, token: &[u8], confidential: bool) -> Result<Vec<u8>> {
        if confidential {
            self.sealed.as_mut().unwrap().unwrap(token)
        } else {
            self.signed.unwrap(token, false)
        }
    }
}

impl Peer {
    /// Complete context establishment and send a signed RFC 4752 layer offer.
    pub async fn offer_gss_layers(&mut self) -> SaslSecurityLayer {
        let initial = self.initiate(mechanism("KERBEROS", "GSSAPI")).await;
        assert_eq!(initial.as_deref(), Some(INITIAL));
        self.sasl(SaslState::Challenge, Some(b"continue".to_vec()))
            .await;
        assert_eq!(self.answer().await, b"continuation");
        self.sasl(SaslState::Challenge, Some(ACCEPTOR.to_vec()))
            .await;
        assert!(self.answer().await.is_empty());
        let mut signed = SaslSecurityLayer::digest_server(SaslQop::AuthInt, SIGNING);
        let offer = signed.wrap(&[0x07, 0, 0, 96]).unwrap();
        self.sasl(SaslState::Challenge, Some(offer)).await;
        signed
    }

    /// Verify the signed layer selection and switch to the negotiated QOP.
    pub async fn complete_gss(&mut self, qop: SaslQop) {
        let mut signed = self.offer_gss_layers().await;
        let selection = signed.unwrap(&self.answer().await).unwrap();
        let expected = match qop {
            SaslQop::Auth => [1, 0, 0, 0],
            SaslQop::AuthInt => [2, 1, 0, 0],
            SaslQop::AuthConf => [4, 1, 0, 0],
        };
        assert_eq!(selection, expected);
        self.sasl(SaslState::Success, None).await;
        self.layer = match qop {
            SaslQop::Auth => SaslSecurityLayer::plain(),
            SaslQop::AuthInt => signed,
            SaslQop::AuthConf => SaslSecurityLayer::digest_server(qop, SEALING),
        };
        self.max_token = 96;
        self.context(Some("flink"), None).await;
    }
}
