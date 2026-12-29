use super::*;
use crate::ipc::{
    ProtoMessage, SaslAuth, AUTH_PROTOCOL_NONE, AUTH_PROTOCOL_SASL, CONNECTION_CONTEXT_CALL_ID,
    SASL_CALL_ID,
};
use digest::{directives, Proof};
use flink_filesystems::crypto::hex;
use md5::md5;
use SaslQop::*;

#[test]
fn hadoop_sasl_proto_matches_tags_and_preserves_presence() -> Result<()> {
    assert_eq!((AUTH_PROTOCOL_NONE, AUTH_PROTOCOL_SASL), (0, (-33i8) as u8));
    assert_eq!((SASL_CALL_ID, CONNECTION_CONTEXT_CALL_ID), (-33, -3));
    let auth = SaslAuth {
        method: "TOKEN".into(),
        mechanism: "DIGEST-MD5".into(),
        protocol: Some(String::new()),
        server_id: Some("default".into()),
        challenge: Some(vec![0, 255]),
    };
    let bytes = b"\x0a\x05TOKEN\x12\x0aDIGEST-MD5\x1a\x00\x22\x07default\x2a\x02\x00\xff";
    assert_eq!(auth.to_proto_bytes(), bytes);
    assert_eq!(SaslAuth::decode_proto(bytes)?, auth);
    let simple = SaslAuth {
        method: "SIMPLE".into(),
        ..Default::default()
    };
    for (n, state) in [
        SaslState::SUCCESS,
        SaslState::NEGOTIATE,
        SaslState::INITIATE,
        SaslState::CHALLENGE,
        SaslState::RESPONSE,
        SaslState::WRAP,
    ]
    .into_iter()
    .enumerate()
    {
        let bare = RpcSaslProto::new(state, None);
        assert_eq!(bare.to_proto_bytes(), [16, n as u8]);
        assert_eq!(bare.version(), 0);
        let msg = RpcSaslProto {
            state,
            version: Some(0),
            token: Some(vec![0, 128]),
            auths: vec![auth.clone(), simple.clone()],
        };
        let mut wire = vec![8, 0, 16, n as u8, 26, 2, 0, 128, 34, bytes.len() as u8];
        wire.extend_from_slice(bytes);
        wire.extend_from_slice(b"\x22\x0a\x0a\x06SIMPLE\x12\x00");
        assert_eq!(msg.to_proto_bytes(), wire);
        assert_eq!(RpcSaslProto::decode_proto(&wire)?, msg);
        assert!(!format!("{msg:?}").contains("128"));
    }
    for bad in [
        &[8, 0][..],
        &[16, 6],
        &[16, 1, 34, 2, 10, 0],
        &[16, 0, 26, 3, 1],
        &[16, 0, 34, 2, 18, 0],
    ] {
        assert!(RpcSaslProto::decode_proto(bad).is_err());
    }
    Ok(())
}

#[test]
fn rfc_1321_and_2831_known_answers_and_server_authentication() -> Result<()> {
    assert_eq!(
        hex(&md5(&[b"a", b"bc"])),
        "900150983cd24fb0d6963f7d28e17f72"
    );
    assert_eq!(
        hex(&md5(&[&[b'a'; 1_000]])),
        "cabe45dcc9ae5b66ba86600cca6b8ba8"
    );
    let proof = Proof::new(
        "chris",
        "elwood.innosoft.com",
        "secret",
        "OA6MG9tEQGm2hh",
        "OA6MHXh6VqTrRk",
        "imap/elwood.innosoft.com",
        Auth,
    );
    assert_eq!(proof.response, "d388dad90d4bbd760a152321f2143af7");
    proof.verify(b"rspauth=ea40f60335c427b5527b84dbabcdfffd")?;
    assert!(proof
        .verify(b"rspauth=d388dad90d4bbd760a152321f2143af7")
        .is_err());
    assert!(proof
        .verify(b"rspauth=ea40f60335c427b5527b84dbabcdfffd,rspauth=x")
        .is_err());
    Ok(())
}

#[test]
fn quoted_lists_escaping_and_qop_priority_are_unambiguous() -> Result<()> {
    let fields = directives(
        br#"nonce="a,\"\\b", realm="first",realm="second",qop="auth,auth-int,auth-conf""#,
    )?;
    assert_eq!(fields["nonce"], "a,\"\\b");
    assert_eq!(fields["realm"], "first");
    assert_eq!(
        SaslQop::negotiate(&[AuthConf, AuthInt], &fields["qop"])?,
        AuthConf
    );
    assert_eq!(
        SaslQop::negotiate(&[AuthInt, AuthConf], r#"qop="auth, auth-conf,auth-int""#)?,
        AuthInt
    );
    assert_eq!(
        SaslQop::negotiate(&[AuthConf, AuthInt], "auth-int,auth")?,
        AuthInt
    );
    assert!(SaslQop::negotiate(&[AuthConf], "auth-int,auth").is_err());
    assert!(SaslQop::negotiate(&[], "auth").is_err());
    for bad in [
        "nonce=\"unterminated",
        "nonce=a,NONCE=b",
        "qop=\"auth\"x",
        "bad",
        "nonce=\"x\n\"",
        "x=,y=z",
    ] {
        assert!(directives(bad.as_bytes()).is_err());
    }
    Ok(())
}

#[test]
fn digest_rejects_premature_success_and_incompatible_offers() -> Result<()> {
    let t = TokenProto {
        identifier: vec![5],
        password: vec![9],
        ..Default::default()
    };
    let offer = SaslAuth::default();
    for challenge in [
        "realm=\"default\"",
        "nonce=x,qop=auth",
        "nonce=x,qop=auth-conf,cipher=\"3des,des\"",
        "nonce=x,qop=auth-conf,cipher=rc4,maxbuf=16",
        "nonce=x,qop=auth-conf,cipher=rc4,algorithm=plain",
    ] {
        let mut client = DigestClient::new(&offer, &t, &[AuthConf])?;
        assert!(client.challenge(challenge.as_bytes()).is_err());
    }
    let mut client = DigestClient::new(&offer, &t, &[Auth])?;
    client.challenge(b"nonce=x,algorithm=md5-sess")?;
    assert!(client.finish(None).is_err());
    assert!(HrpcAuthConfig::from_credentials(&HadoopCredentials::new(), "missing", Auth).is_err());
    Ok(())
}

#[test]
fn rfc_2831_records_match_independent_hmac_and_rc4_vectors() -> Result<()> {
    // Cross-checked with Python hmac.digest and OpenSSL's RC4 over both
    // consecutive plaintext/MAC pairs, using H(A1) = 00 01 ... 0f.
    let key = std::array::from_fn(|i| i as u8);
    for (qop, first, second, reply) in [
        (
            AuthInt,
            "687270632d7639740e7cc37592440cfe87000100000000",
            "00000001ff16913915c7cd5f3ca9c4000100000001",
            "687270632d76393dd176a3bfd704925c4e000100000000",
        ),
        (
            AuthConf,
            "520341eb4e9ab73c1dd8c62b201bce404c000100000000",
            "d8b3c482449884080d89a6a8aa8ba3000100000001",
            "d467855887265685843b8dfab32f6257bc000100000000",
        ),
    ] {
        let mut client = SaslSecurityLayer::digest_client(qop, key);
        let mut server = SaslSecurityLayer::digest_server(qop, key);
        for (msg, expected) in [(&b"hrpc-v9"[..], first), (b"\0\0\0\x01\xff", second)] {
            let token = client.wrap(msg)?;
            assert_eq!(hex(&token), expected);
            assert_eq!(server.unwrap(&token)?, msg);
        }
        let token = server.wrap(b"hrpc-v9")?;
        assert_eq!(hex(&token), reply);
        assert_eq!(client.unwrap(&token)?, b"hrpc-v9");
        assert!(client.unwrap(&token).is_err());
    }
    Ok(())
}

#[test]
fn records_reject_corruption_reflection_replay_and_truncation() -> Result<()> {
    for qop in [AuthInt, AuthConf] {
        let key = [7; 16];
        let mut client = SaslSecurityLayer::digest_client(qop, key);
        let token = client.wrap(b"rpc secret")?;
        for i in 0..token.len() {
            let mut corrupt = token.clone();
            corrupt[i] ^= 1;
            assert!(SaslSecurityLayer::digest_server(qop, key)
                .unwrap(&corrupt)
                .is_err());
            assert!(SaslSecurityLayer::digest_server(qop, key)
                .unwrap(&token[..i])
                .is_err());
        }
        assert!(client.unwrap(&token).is_err());
        let mut server = SaslSecurityLayer::digest_server(qop, key);
        assert_eq!(server.unwrap(&token)?, b"rpc secret");
        assert!(server.unwrap(&token).is_err());
        assert!(SaslSecurityLayer::digest_server(qop, [8; 16])
            .unwrap(&token)
            .is_err());
    }
    let mut plain = SaslSecurityLayer::plain();
    assert_eq!(plain.wrap(b"hrpc")?, b"hrpc");
    assert_eq!(plain.unwrap(b"reply")?, b"reply");
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn system_provider_returns_an_error_for_a_missing_ticket_cache() {
    let config = KerberosConfig {
        principal: "flink".into(),
        realm: "EXAMPLE.INVALID".into(),
        service_principal: "yarn/localhost".into(),
        credential: KerberosCredential::TicketCache("FILE:/dev/null/missing-ccache".into()),
        provider: std::sync::Arc::new(SystemGssapiProvider),
    };
    let error = config
        .provider
        .create(&config)
        .err()
        .expect("no credentials");
    assert!(!format!("{error} {config:?}").contains("missing-ccache"));
}
