use super::hadoop_credentials::{read_text, read_vint, write_text, write_vint};
use super::*;
use crate::{
    client::tests::{ok, response, Server},
    ipc::{ContainerLaunchContextProto, ProtoMessage},
    DelegationTokens, HttpYarnClient, YarnClient,
};
use flink_filesystems::{FileSystem, HadoopFileSystem, Path};
use rh_common_error::{ErrorCode, Result};
use serde_json::json;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn security() -> YarnSecurityConfig {
    YarnSecurityConfig {
        principal: Some("flink@EXAMPLE.ORG".into()),
        keytab_path: Some("/local/flink.keytab".into()),
        spnego_token: Some("kerberos-ticket".into()),
        delegation_token: Some("token+/=".into()),
        renew_interval_ms: 60_000,
        token_expiry_ms: Some(unix_ms() + 600_000),
    }
}

#[tokio::test]
async fn static_credentials_have_exact_expiry_and_redacted_errors() -> Result<()> {
    let mut config = security();
    let expiry = config.token_expiry_ms.unwrap();
    assert!(!config.is_expired_at(expiry - 1));
    assert!(config.is_expired_at(expiry));
    assert!(!format!("{config:?}").contains("ticket"));
    assert!(!format!("{config:?}").contains("token+/="));
    assert!(!format!("{config:?}").contains(".keytab"));
    let snapshot = config.webhdfs_config("http://namenode:9870")?;
    assert_eq!(snapshot.endpoint, "http://namenode:9870");
    assert_eq!(
        snapshot.kerberos_auth_header.as_deref(),
        Some("Negotiate kerberos-ticket")
    );
    assert_eq!(snapshot.delegation_token, config.delegation_token);
    config.token_expiry_ms = Some(1);
    assert!(config.is_expired());
    let provider = StaticDelegationTokenProvider::new(config);
    assert_eq!(
        provider.credentials().await.unwrap_err().code(),
        ErrorCode::State
    );
    assert!(provider.webhdfs_config("").await.is_err());
    let mut config = security();
    config.spnego_token = Some("ticket\r\nInjected: secret".into());
    let err = StaticDelegationTokenProvider::new(config)
        .credentials()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Config);
    assert!(!format!("{err}").contains("secret"));
    Ok(())
}

#[tokio::test]
async fn expired_token_is_replaced_once_for_concurrent_requests() -> Result<()> {
    let deadline = unix_ms() + 600_000;
    let server = Server::new([
        ok(json!({"token":"fresh+/=", "expiration-time":deadline})),
        ok(json!({"apps":null})),
        ok(json!({"apps":null})),
    ])
    .await;
    let mut auth = security();
    auth.token_expiry_ms = Some(1);
    let manager = Arc::new(RenewingDelegationTokenManager::new(auth, server.config())?);
    let client = HttpYarnClient::new(server.config())?.with_token_provider(manager.clone());
    let (a, b) = tokio::join!(client.list_applications(), client.list_applications());
    assert!(a?.is_empty() && b?.is_empty());
    let namenode = Server::new([ok(json!({"FileStatus":{"type":"FILE"}}))]).await;
    let snapshot = manager.webhdfs_config(&namenode.url).await?;
    assert_eq!(snapshot.delegation_token.as_deref(), Some("fresh+/="));
    let exists = tokio::task::spawn_blocking(move || {
        HadoopFileSystem::new(snapshot).exists(&Path::parse("hdfs://cluster/staged.jar")?)
    })
    .await
    .unwrap()?;
    assert!(exists);
    let hdfs = namenode.requests().await;
    assert_eq!(
        hdfs[0].line,
        "GET /webhdfs/v1/staged.jar?op=GETFILESTATUS&delegation=fresh%2B%2F%3D"
    );
    assert_eq!(
        hdfs[0].headers["authorization"],
        "Negotiate kerberos-ticket"
    );
    assert_eq!(hdfs[0].headers["x-hadoop-delegation-token"], "fresh+/=");
    assert_eq!(manager.credentials().await?.token_expiry_ms, Some(deadline));
    let reqs = server.requests().await;
    assert_eq!(reqs[0].line, "POST /ws/v1/cluster/delegation-token");
    assert_eq!(reqs[0].body, json!({"renewer":"flink@EXAMPLE.ORG"}));
    assert!(!reqs[0].headers.contains_key("x-hadoop-delegation-token"));
    for req in &reqs {
        assert_eq!(req.headers["authorization"], "Negotiate kerberos-ticket");
        assert!(!format!("{req:?}").contains("flink.keytab"));
    }
    for req in &reqs[1..] {
        assert_eq!(
            req.line,
            "GET /ws/v1/cluster/apps?delegation=fresh%2B%2F%3D"
        );
        assert_eq!(req.headers["x-hadoop-delegation-token"], "fresh+/=");
    }
    Ok(())
}

#[tokio::test]
async fn renews_before_expiry_and_retains_token_when_only_deadline_changes() -> Result<()> {
    let deadline = unix_ms() + 900_000;
    let server = Server::new([
        ok(json!({"expiration-time":deadline})),
        ok(json!({"apps":{"app":[]}})),
    ])
    .await;
    let mut auth = security();
    auth.token_expiry_ms = Some(unix_ms() + 30_000);
    let manager = Arc::new(RenewingDelegationTokenManager::new(auth, server.config())?);
    let client = HttpYarnClient::new(server.config())?.with_token_provider(manager.clone());
    assert!(client.list_applications().await?.is_empty());
    assert_eq!(manager.credentials().await?.token_expiry_ms, Some(deadline));
    let reqs = server.requests().await;
    assert_eq!(
        reqs[0].line,
        "POST /ws/v1/cluster/delegation-token/expiration"
    );
    assert_eq!(
        reqs[0].headers["hadoop-yarn-rm-delegation-token"],
        "token+/="
    );
    assert_eq!(
        reqs[0].headers["authorization"],
        "Negotiate kerberos-ticket"
    );
    assert!(!reqs[0].headers.contains_key("x-hadoop-delegation-token"));
    assert_eq!(reqs[1].headers["x-hadoop-delegation-token"], "token+/=");
    Ok(())
}

#[tokio::test]
async fn timer_renews_during_idle_period_without_a_second_consumer() -> Result<()> {
    let deadline = unix_ms() + 900_000;
    let server = Server::new([ok(json!({"expiration-time":deadline}))]).await;
    let mut auth = security();
    auth.renew_interval_ms = 50;
    let manager = RenewingDelegationTokenManager::new(auth, server.config())?;
    manager.credentials().await?;
    let requests = server.requests().await;
    assert_eq!(
        requests[0].line,
        "POST /ws/v1/cluster/delegation-token/expiration"
    );
    assert_eq!(manager.credentials().await?.token_expiry_ms, Some(deadline));
    Ok(())
}

#[tokio::test]
async fn failed_replacement_never_sends_expired_credentials_or_untrusted_redirects() -> Result<()> {
    let server = Server::new([
        response(403, "", "token+/="),
        response(
            307,
            "Location: http://127.0.0.1:1/apps?delegation=token\r\n",
            "",
        ),
    ])
    .await;
    let mut expired = security();
    expired.token_expiry_ms = Some(1);
    let manager = RenewingDelegationTokenManager::new(expired, server.config())?;
    let client = HttpYarnClient::new(server.config())?.with_token_provider(Arc::new(manager));
    let err = client.list_applications().await.unwrap_err();
    assert!(err.message.contains("403"));
    assert!(!err.message.contains("token+/="));
    let provider = StaticDelegationTokenProvider::new(security());
    let client = HttpYarnClient::new(server.config())?.with_token_provider(Arc::new(provider));
    let err = client.list_applications().await.unwrap_err();
    assert!(err.message.contains("unconfigured"));
    assert!(!err.message.contains("delegation="));
    let reqs = server.requests().await;
    assert_eq!(reqs[0].line, "POST /ws/v1/cluster/delegation-token");
    assert_eq!(
        reqs[1].line,
        "GET /ws/v1/cluster/apps?delegation=token%2B%2F%3D"
    );
    Ok(())
}

#[test]
fn writable_vint_sign_markers_and_big_endian_magnitudes() -> Result<()> {
    for (n, expected) in [
        (i32::MIN, &[0x84, 0x7f, 0xff, 0xff, 0xff][..]),
        (-257, &[0x86, 1, 0]),
        (-256, &[0x87, 0xff]),
        (-113, &[0x87, 0x70]),
        (-112, &[0x90]),
        (-1, &[0xff]),
        (0, &[0]),
        (127, &[127]),
        (128, &[0x8f, 0x80]),
        (255, &[0x8f, 0xff]),
        (256, &[0x8e, 1, 0]),
        (65_536, &[0x8d, 1, 0, 0]),
        (i32::MAX, &[0x8c, 0x7f, 0xff, 0xff, 0xff]),
    ] {
        let mut encoded = Vec::new();
        write_vint(n, &mut encoded);
        assert_eq!(encoded, expected);
        encoded.push(42);
        let mut input = &encoded[..];
        assert_eq!(read_vint(&mut input)?, n);
        assert_eq!(input, &[42]);
        for end in 0..expected.len() {
            assert!(read_vint(&mut &expected[..end]).is_err());
        }
    }
    for mut bad in [
        &[0x8c, 0x80, 0, 0, 0][..], // positive overflow
        &[0x84, 0x80, 0, 0, 0],     // negative overflow
        &[0x8b, 1, 0, 0, 0, 0],     // VLong outside the integer range
    ] {
        assert_eq!(
            read_vint(&mut bad).unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    Ok(())
}

#[test]
fn writable_text_lengths_count_utf8_bytes() -> Result<()> {
    let name = "λ".repeat(64);
    let mut buf = Vec::new();
    write_text(&name, &mut buf)?;
    write_text("a\0中", &mut buf)?;
    assert_eq!(&buf[..2], &[0x8f, 0x80]);
    assert_eq!(&buf[2..130], name.as_bytes());
    assert_eq!(&buf[130..], &[5, b'a', 0, 0xe4, 0xb8, 0xad]);
    let mut input = &buf[..];
    assert_eq!(read_text(&mut input)?, name);
    assert_eq!(read_text(&mut input)?, "a\0中");
    assert!(input.is_empty());
    for mut bad in [
        &[0xff][..],
        &[1, 0xff],
        &[2, 1],
        &[0x8c, 0x7f, 0xff, 0xff, 0xff],
    ] {
        assert!(read_text(&mut bad).is_err());
    }
    Ok(())
}

fn sample_token() -> DelegationToken {
    TokenProto {
        identifier: vec![0, 0xff],
        password: vec![0x80],
        kind: "K".into(),
        service: "rm".into(),
    }
}

fn sample_credentials() -> HadoopCredentials {
    let mut credentials = HadoopCredentials::new();
    credentials.add_token("a", sample_token());
    credentials.add_secret_key("s", [0, 0xff, 1]);
    credentials
}

// Hand-assembled Writable and protobuf streams for the same token and secret.
const WRITABLE: &[u8] = &[
    b'H', b'D', b'T', b'S', 0, 1, 1, b'a', // one token under alias "a"
    2, 0, 0xff, 1, 0x80, 1, b'K', 2, b'r', b'm', 1, 1, b's', 3, 0, 0xff,
    1, // one secret under alias "s"
];

const PROTOBUF: &[u8] = &[
    b'H', b'D', b'T', b'S', 1, 31, // delimited CredentialsProto
    0x0a, 19, 0x0a, 1, b'a', 0x12, 14, // token entry with a 14-byte TokenProto
    0x0a, 2, 0, 0xff, 0x12, 1, 0x80, 0x1a, 1, b'K', 0x22, 2, b'r', b'm', 0x12, 8, 0x0a, 1, b's',
    0x1a, 3, 0, 0xff, 1, // secret entry
];

#[test]
fn hdts_v0_matches_writable_stream_and_opaque_launch_buffer() -> Result<()> {
    let credentials = sample_credentials();
    assert_eq!(credentials.write_token_storage_v0()?, WRITABLE);
    let parsed = HadoopCredentials::read_token_storage(WRITABLE)?;
    assert_eq!(parsed, credentials);
    assert_eq!(parsed.get_token("a"), Some(&sample_token()));
    assert_eq!(parsed.get_secret_key("s"), Some(&[0, 0xff, 1][..]));
    let opaque = DelegationTokens::try_from(&parsed)?;
    assert_eq!(opaque.0, WRITABLE);
    assert_eq!(HadoopCredentials::try_from(&opaque)?, parsed);
    assert_eq!(
        HadoopCredentials::new().write_token_storage_v0()?,
        b"HDTS\0\0\0"
    );
    Ok(())
}

#[test]
fn hdts_v1_matches_delimited_credentials_and_required_empty_token_fields() -> Result<()> {
    let credentials = sample_credentials();
    assert_eq!(credentials.write_token_storage_v1()?, PROTOBUF);
    let parsed = HadoopCredentials::read_token_storage(PROTOBUF)?;
    assert_eq!(parsed, credentials);
    assert_eq!(parsed.write_token_storage_v0()?, WRITABLE);
    let (storage, used) = CredentialsProto::decode_delimited(&PROTOBUF[5..])?;
    assert_eq!(used, 32);
    assert_eq!(storage.tokens[0].alias, "a");
    assert_eq!(storage.tokens[0].token.as_ref(), Some(&sample_token()));
    assert_eq!(
        storage.secrets[0].secret.as_deref(),
        Some(&[0, 0xff, 1][..])
    );
    assert_eq!(storage, CredentialsProto::from(&parsed));
    assert_eq!(sample_token().to_proto_bytes(), PROTOBUF[13..27]);
    assert_eq!(TokenProto::decode_proto(&PROTOBUF[13..27])?, sample_token());
    assert_eq!(
        TokenProto::default().to_proto_bytes(),
        [10, 0, 18, 0, 26, 0, 34, 0]
    );
    assert_eq!(
        HadoopCredentials::new().write_token_storage_v1()?,
        b"HDTS\x01\0"
    );
    Ok(())
}

#[test]
fn both_hdts_versions_are_opaque_launch_context_tokens() -> Result<()> {
    let credentials = sample_credentials();
    for (storage, expected) in [
        (credentials.write_token_storage_v0()?, WRITABLE),
        (credentials.write_token_storage_v1()?, PROTOBUF),
    ] {
        let launch = ContainerLaunchContextProto {
            tokens: Some(storage),
            ..Default::default()
        };
        let encoded = launch.to_proto_bytes();
        assert_eq!(encoded[..2], [0x12, expected.len() as u8]);
        assert_eq!(&encoded[2..], expected);
        let decoded = ContainerLaunchContextProto::decode_proto(&encoded)?;
        let opaque = DelegationTokens(decoded.tokens.unwrap());
        assert_eq!(HadoopCredentials::try_from(&opaque)?, credentials);
    }
    Ok(())
}

#[test]
fn merges_keep_existing_aliases_and_support_long_binary_values() -> Result<()> {
    let mut local = sample_credentials();
    let mut remote = HadoopCredentials::new();
    let token = TokenProto {
        identifier: vec![42; 256],
        password: vec![0x80; 128],
        kind: "secret-kind".into(),
        service: "private-service".into(),
    };
    let alias = "密钥".repeat(24);
    remote.add_token("a", token.clone());
    remote.add_token(&alias, token.clone());
    remote.add_secret_key("s", [100]);
    remote.add_secret_key(&alias, vec![0xff; 17_000]);
    local.merge_from(&remote);
    assert_eq!(local.get_token("a"), Some(&sample_token()));
    assert_eq!(local.get_token(&alias), Some(&token));
    assert_eq!(local.get_secret_key("s"), Some(&[0, 0xff, 1][..]));
    assert_eq!(local.get_secret_key(&alias).unwrap().len(), 17_000);
    assert!(local.get_token("missing").is_none());
    assert!(local.get_secret_key("missing").is_none());
    let storage = CredentialsProto::from(&local);
    for debug in [
        format!("{local:?}"),
        format!("{token:?}"),
        format!("{storage:?}"),
    ] {
        assert!(!debug.contains("42, 42"));
        assert!(!debug.contains("secret-kind"));
        assert!(!debug.contains("private-service"));
        assert!(!debug.contains(&alias));
    }
    for encoded in [
        local.write_token_storage_v0()?,
        local.write_token_storage_v1()?,
    ] {
        assert_eq!(HadoopCredentials::read_token_storage(&encoded)?, local);
    }
    local.add_token("a", token.clone());
    local.add_secret_key("s", []);
    assert_eq!(local.get_token("a"), Some(&token));
    assert_eq!(local.get_secret_key("s"), Some(&[][..]));
    Ok(())
}

#[test]
fn credentials_reject_truncation_invalid_headers_entries_and_lengths() {
    for stream in [WRITABLE, PROTOBUF] {
        for end in 0..stream.len() {
            let error = HadoopCredentials::read_token_storage(&stream[..end]).unwrap_err();
            assert_eq!(
                error.code(),
                ErrorCode::Serialization,
                "prefix of length {end}"
            );
        }
        let mut trailing = stream.to_vec();
        trailing.push(0);
        assert!(HadoopCredentials::read_token_storage(&trailing).is_err());
    }
    for bad in [
        &b"XXXX\0\0\0"[..],
        b"HDTS\x02\0",
        b"HDTS\0\xff\0",
        b"HDTS\0\0\xff",
        b"HDTS\0\x01\xff",                   // negative alias length
        b"HDTS\0\0\x01\0\xff",               // negative secret length
        b"HDTS\0\x8c\x7f\xff\xff\xff",       // huge count with no entries
        b"HDTS\x01\x02\x0a\0",               // missing alias
        b"HDTS\x01\x04\x0a\x02\x0a\0",       // missing token
        b"HDTS\x01\x06\x0a\x04\x0a\0\x1a\0", // secret in the token list
        b"HDTS\x01\x04\x12\x02\x0a\0",       // missing secret
        b"HDTS\x01\x06\x0a\x04\x0a\0\x12\0", // token missing required fields
    ] {
        let error = HadoopCredentials::read_token_storage(bad).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Serialization);
    }
}
