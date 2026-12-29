//! Loopback Hadoop SASL, including authenticated failures before the IPC context.
use flink_yarn::ipc::*;
use flink_yarn_tests::{
    exchange,
    hrpc_harness::{identity, response, Peer, AMRM},
    listen,
    sasl_harness::*,
    token_harness::token,
};
use rh_common_error::ErrorCode;

const QOPS: [SaslQop; 3] = [SaslQop::Auth, SaslQop::AuthInt, SaslQop::AuthConf];

#[tokio::test]
async fn simple_and_token_fallback_require_explicit_unprotected_auth() {
    let (listener, addr) = listen().await;
    exchange(
        async { Peer::simple(listener, AMRM).await.echo().await },
        check_echo(addr, HrpcAuthConfig::default(), None),
    )
    .await;

    for (qop, allow) in [
        (SaslQop::Auth, false),
        (SaslQop::Auth, true),
        (SaslQop::AuthInt, true),
        (SaslQop::AuthConf, true),
    ] {
        let (listener, addr) = listen().await;
        let auth = HrpcAuthConfig::token(token("AMRM", "rm"), qop).with_simple_fallback(allow);
        let allowed = allow && qop == SaslQop::Auth;
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            if allowed {
                peer.fallback().await;
                peer.echo().await;
            } else {
                peer.offer(SaslAuth {
                    method: "SIMPLE".into(),
                    ..Default::default()
                })
                .await;
                peer.eof().await;
            }
        };
        let client = async {
            if allowed {
                check_echo(addr, auth, None).await;
            } else {
                rejected(addr, auth, ErrorCode::Rpc, "SIMPLE fallback denied").await;
            }
        };
        exchange(server, client).await;
    }
}

#[tokio::test]
async fn digest_all_qops_fragment_requests_and_coalesce_reversed_replies() {
    let credential = token("YARN_AM_RM_TOKEN", "scheduler");
    for qop in QOPS {
        for initial in [false, true] {
            let (listener, addr) = listen().await;
            let server = async {
                let mut peer = Peer::digest(listener, AMRM, &credential, qop, initial).await;
                let before = peer.records();
                let (first, a) = peer.call::<StringStringMapProto>("echo").await;
                let (second, b) = peer.call::<StringStringMapProto>("echo").await;
                assert_ne!(a.key, b.key);
                if qop == SaslQop::Auth {
                    assert_eq!(peer.records(), 0);
                } else {
                    assert!(peer.records() - before >= 12);
                }
                let replies = [response(second.call_id, &b), response(first.call_id, &a)].concat();
                // Split the first length prefix, then coalesce the rest with the second frame.
                peer.send(&replies[..2]).await;
                peer.send(&replies[2..]).await;
                peer.eof().await;
            };
            let client = async {
                let auth = HrpcAuthConfig::token(credential.clone(), qop);
                let rpc = HrpcClient::connect_with_config(addr, AMRM, identity().with_auth(auth))
                    .await
                    .unwrap();
                assert_eq!(rpc.negotiated_qop(), Some(qop));
                let a = echo_body("left");
                let b = echo_body("right");
                let (left, right) = tokio::try_join!(
                    rpc.call::<StringStringMapProto>("echo", &a),
                    rpc.call::<StringStringMapProto>("echo", &b)
                )
                .unwrap();
                assert_eq!((left, right), (a, b));
                rpc.shutdown().await;
            };
            exchange(server, client).await;
        }
    }
}

#[tokio::test]
async fn kerberos_multi_round_context_and_signed_rfc4752_selection_for_all_qops() {
    for qop in QOPS {
        let (listener, addr) = listen().await;
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            peer.complete_gss(qop).await;
            peer.echo().await;
            assert_eq!(peer.records() == 0, qop == SaslQop::Auth);
        };
        let auth = kerberos(qop, true).with_qops([qop, SaslQop::Auth]);
        exchange(server, check_echo(addr, auth, Some(qop))).await;
    }
}

#[tokio::test]
async fn protected_calls_reject_corruption_truncation_replay_gaps_and_cleartext() {
    let credential = token("YARN_AM_RM_TOKEN", "scheduler");
    for qop in [SaslQop::AuthInt, SaslQop::AuthConf] {
        for fault in [
            Corruption::BitFlip,
            Corruption::Truncated,
            Corruption::Replay,
            Corruption::Gap,
            Corruption::Plaintext,
        ] {
            let (listener, addr) = listen().await;
            let server = async {
                let mut peer = Peer::digest(listener, AMRM, &credential, qop, true).await;
                let (h, body) = peer.call::<StringStringMapProto>("echo").await;
                peer.corrupt(&response(h.call_id, &body), fault).await;
                peer.eof().await;
            };
            let client = async {
                let auth = HrpcAuthConfig::token(credential.clone(), qop);
                let rpc = HrpcClient::connect_with_config(addr, AMRM, identity().with_auth(auth))
                    .await
                    .unwrap();
                let err = rpc
                    .call::<StringStringMapProto>("echo", &echo_body("pending"))
                    .await
                    .unwrap_err();
                if matches!(fault, Corruption::Plaintext) {
                    assert_eq!(err.code(), ErrorCode::Serialization);
                    assert!(err.message.contains("non-SASL"));
                } else {
                    assert_eq!(err.code(), ErrorCode::Rpc, "{qop:?} {fault:?}");
                    assert!(err.message.contains("MAC, type or sequence"));
                }
                assert!(rpc.is_closed());
            };
            exchange(server, client).await;
        }
    }
}

#[tokio::test]
async fn digest_rejects_bad_password_challenge_and_server_authentication() {
    let credential = token("YARN_AM_RM_TOKEN", "scheduler");
    for (fault, reason) in [
        (InvalidDigest::WrongPassword, "FatalUnauthorized"),
        (InvalidDigest::ForgedProof, "invalid DIGEST-MD5 rspauth"),
        (
            InvalidDigest::MissingProof,
            "missing or repeated DIGEST-MD5 rspauth",
        ),
    ] {
        let (listener, addr) = listen().await;
        let mut supplied = credential.clone();
        if matches!(fault, InvalidDigest::WrongPassword) {
            supplied.password.push(42);
        }
        let auth = HrpcAuthConfig::token(supplied, SaslQop::Auth);
        assert!(!format!("{auth:?}").contains("test-password"));
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            peer.reject_digest(&credential, fault).await;
        };
        exchange(server, rejected(addr, auth, ErrorCode::Rpc, reason)).await;
    }
    for (challenge, reason) in [
        ("realm=loopback", "missing DIGEST-MD5 nonce"),
        ("nonce=x,nonce=y", "malformed DIGEST-MD5 directives"),
        ("nonce=x,qop=auth", "no compatible SASL QOP"),
        ("nonce=x,qop=auth-int,maxbuf=16", "maxbuf too small"),
    ] {
        let (listener, addr) = listen().await;
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            let mut offer = mechanism("TOKEN", "DIGEST-MD5");
            offer.challenge = Some(challenge.as_bytes().to_vec());
            peer.offer(offer).await;
            peer.eof().await;
        };
        let auth = HrpcAuthConfig::token(credential.clone(), SaslQop::AuthInt);
        exchange(server, rejected(addr, auth, ErrorCode::Rpc, reason)).await;
    }
}

#[tokio::test]
async fn sasl_rejects_wrong_service_unsupported_mechanism_version_and_error_status() {
    let (listener, addr) = listen().await;
    let mut invalid = kerberos(SaslQop::Auth, true);
    if let SaslAuthConfig::Kerberos(config) = &mut invalid.mechanism {
        config.credential = KerberosCredential::Keytab("/private/test.keytab".into());
        config.realm = "OTHER.REALM".into();
    }
    assert!(!format!("{invalid:?}").contains("test.keytab"));
    rejected(addr, invalid, ErrorCode::Config, "inconsistent Kerberos").await;
    assert_eq!(
        listener.into_std().unwrap().accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let (listener, addr) = listen().await;
    let server = async {
        let mut peer = Peer::negotiate(listener, AMRM).await;
        peer.offer_gss_layers().await;
        peer.eof().await;
    };
    exchange(
        server,
        rejected(
            addr,
            kerberos(SaslQop::AuthConf, false),
            ErrorCode::Rpc,
            "no compatible SASL QOP",
        ),
    )
    .await;

    let mut foreign = mechanism("KERBEROS", "GSSAPI");
    foreign.server_id = Some("other.test".into());
    for (offer, reason) in [
        (foreign, "unexpected Kerberos server principal"),
        (
            mechanism("KERBEROS", "PLAIN"),
            "no compatible Hadoop SASL mechanism",
        ),
    ] {
        let (listener, addr) = listen().await;
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            peer.offer(offer).await;
            peer.eof().await;
        };
        exchange(
            server,
            rejected(addr, kerberos(SaslQop::Auth, true), ErrorCode::Rpc, reason),
        )
        .await;
    }
    for (version, code, reason) in [
        (
            Some(1),
            ErrorCode::Serialization,
            "invalid Hadoop SASL envelope",
        ),
        (Some(0), ErrorCode::Rpc, "expected SASL negotiation offer"),
        (None, ErrorCode::Rpc, "ErrorApplication"),
    ] {
        let (listener, addr) = listen().await;
        let server = async {
            let mut peer = Peer::negotiate(listener, AMRM).await;
            if version.is_some() {
                peer.raw(&response(
                    -33,
                    &RpcSaslProto {
                        version,
                        state: SaslState::Response,
                        ..Default::default()
                    },
                ))
                .await;
            } else {
                peer.exception(
                    -33,
                    RpcStatusProto::Error,
                    RpcErrorCodeProto::ErrorApplication,
                )
                .await;
            }
            peer.eof().await;
        };
        exchange(
            server,
            rejected(addr, kerberos(SaslQop::Auth, true), code, reason),
        )
        .await;
    }
}
