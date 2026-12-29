//! Hadoop SASL negotiation and record fixtures for a local IPC peer.
use crate::hrpc_harness::{response, Peer};
use flink_yarn::ipc::*;
use tokio::net::TcpListener;

impl Peer {
    /// Accept SASL and verify the initial, empty NEGOTIATE request.
    pub async fn negotiate(listener: TcpListener, protocol: &'static str) -> Self {
        let mut peer = Self::accept(listener, protocol, 0xdf).await;
        let first = peer.control(SaslState::Negotiate).await;
        assert!(first.auths.is_empty() && first.token.is_none());
        peer
    }

    /// Send a control record with the SASL control call ID.
    pub async fn sasl(&mut self, state: SaslState, token: Option<Vec<u8>>) {
        self.raw(&response(
            -33,
            &RpcSaslProto {
                state,
                token,
                ..Default::default()
            },
        ))
        .await;
    }
}

mod digest;
mod gssapi;

pub use digest::InvalidDigest;
pub use gssapi::kerberos;

/// Make a SASL offer for the pinned test service.
pub fn mechanism(method: &str, mechanism: &str) -> SaslAuth {
    SaslAuth {
        method: method.into(),
        mechanism: mechanism.into(),
        protocol: Some("yarn".into()),
        server_id: Some("rm.test".into()),
        challenge: None,
    }
}

/// One violation of the protected Hadoop record stream.
#[derive(Clone, Copy, Debug)]
pub enum Corruption {
    /// Flip one payload bit while preserving the MAC and sequence.
    BitFlip,
    /// Remove part of the signed or encrypted body.
    Truncated,
    /// Repeat an already verified record.
    Replay,
    /// Skip the expected record number.
    Gap,
    /// Bypass the WRAP envelope.
    Plaintext,
}

impl Peer {
    /// Advertise one mechanism, including any initial challenge.
    pub async fn offer(&mut self, auth: SaslAuth) {
        self.raw(&response(
            -33,
            &RpcSaslProto {
                state: SaslState::Negotiate,
                auths: vec![auth],
                ..Default::default()
            },
        ))
        .await;
    }

    async fn initiate(&mut self, mut auth: SaslAuth) -> Option<Vec<u8>> {
        self.offer(auth.clone()).await;
        auth.challenge = None;
        let msg = self.control(SaslState::Initiate).await;
        assert_eq!(msg.auths, [auth]);
        msg.token
    }

    async fn answer(&mut self) -> Vec<u8> {
        let msg = self.control(SaslState::Response).await;
        assert!(msg.auths.is_empty());
        msg.token.unwrap()
    }

    /// Hadoop switches to SIMPLE immediately after INITIATE, without a SUCCESS.
    pub async fn fallback(&mut self) {
        let auth = SaslAuth {
            method: "SIMPLE".into(),
            ..Default::default()
        };
        assert!(self.initiate(auth).await.is_none());
        self.context(Some("flink"), Some("launcher")).await;
    }

    /// Send a malformed response while the application has a pending RPC.
    pub async fn corrupt(&mut self, bytes: &[u8], fault: Corruption) {
        let data = if matches!(fault, Corruption::Replay) {
            &bytes[..2]
        } else {
            bytes
        };
        let mut token = self.layer.wrap(data).unwrap();
        match fault {
            Corruption::BitFlip => token[0] ^= 1,
            Corruption::Truncated => {
                token.truncate(12);
            }
            Corruption::Replay => {
                // Authenticate half a length prefix so the RPC is still pending at replay.
                self.sasl(SaslState::Wrap, Some(token.clone())).await;
            }
            Corruption::Gap => token = self.layer.wrap(bytes).unwrap(),
            Corruption::Plaintext => return self.raw(bytes).await,
        }
        self.sasl(SaslState::Wrap, Some(token)).await;
    }
}

/// A request that exceeds the small negotiated record size in both mechanisms.
pub fn echo_body(key: &str) -> StringStringMapProto {
    StringStringMapProto {
        key: Some(key.into()),
        value: Some("YARN loopback payload ".repeat(12)),
    }
}

/// Run an echo RPC and check the resulting authentication mode.
pub async fn check_echo(addr: std::net::SocketAddr, auth: HrpcAuthConfig, qop: Option<SaslQop>) {
    let rpc = HrpcClient::connect_with_config(
        addr,
        crate::hrpc_harness::AMRM,
        crate::hrpc_harness::identity().with_auth(auth),
    )
    .await
    .unwrap();
    assert_eq!(rpc.negotiated_qop(), qop);
    let request = echo_body("hello");
    let reply: StringStringMapProto = rpc.call("echo", &request).await.unwrap();
    assert_eq!(reply, request);
    rpc.shutdown().await;
}

/// Check handshake failure without exposing any test password in diagnostics.
pub async fn rejected(
    addr: std::net::SocketAddr,
    auth: HrpcAuthConfig,
    code: rh_common_error::ErrorCode,
    reason: &str,
) {
    let error = HrpcClient::connect_with_config(
        addr,
        crate::hrpc_harness::AMRM,
        crate::hrpc_harness::identity().with_auth(auth),
    )
    .await
    .err()
    .expect("handshake unexpectedly succeeded");
    assert_eq!(error.code(), code, "{error}");
    assert!(error.message.contains(reason), "{error}");
    assert!(!error.message.contains("test-password"));
}

impl Peer {
    /// Return the entire request including the part after the first record boundary.
    pub async fn echo(&mut self) {
        let (h, body) = self.call::<StringStringMapProto>("echo").await;
        assert_eq!(body, echo_body("hello"));
        self.reply(h.call_id, &body).await;
        self.eof().await;
    }
}
