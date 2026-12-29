//! HDTS codecs, authenticated AM-to-NM credential delivery and RM token leases.
use flink_filesystems::{crypto::base64, FileSystemRegistry};
use flink_yarn::{
    ipc::{apache::AllocateResponseProto, ProtoMessage, StartContainersResponseProto},
    security::hadoop_credentials::{read_vint, write_vint},
    CredentialsKVProto, CredentialsProto, DefaultYarnResourceManagerClientFactory,
    DelegationTokenProvider, DelegationTokens, HadoopCredentials, HrpcAuthConfig, HttpYarnClient,
    MockYarnClient, RenewingDelegationTokenManager, SaslQop, StaticDelegationTokenProvider,
    TokenProto, YarnClient, YarnClusterDescriptor, YarnConfigOptions, YarnResourceManagerDriver,
    YarnSecurityConfig,
};
use flink_yarn_tests::{
    exchange,
    hrpc_harness::{grant, scheduler, worker, Peer, AMRM, NM, TRACKING},
    listen,
    tls_harness::{ok, Mode, Rm},
    token_harness::*,
};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result};
use serde_json::json;
use std::sync::Arc;
use tokio::{sync::Barrier, task::JoinSet};

#[test]
fn hdts_writable_and_protobuf_match_wire_vectors_merge_and_redact_secrets() -> Result<()> {
    let mut small = HadoopCredentials::new();
    let binary = TokenProto {
        identifier: vec![1, 2],
        password: vec![255],
        kind: "K".into(),
        service: "s".into(),
    };
    small.add_token("a", binary.clone());
    small.add_secret_key("z", [128]);
    assert_eq!(
        small.write_token_storage_v0()?,
        b"HDTS\x00\x01\x01a\x02\x01\x02\x01\xff\x01K\x01s\x01\x01z\x01\x80"
    );
    let proto = b"\x0a\x02\x01\x02\x12\x01\xff\x1a\x01K\x22\x01s";
    assert_eq!(binary.to_proto_bytes(), proto);
    assert_eq!(TokenProto::decode_proto(proto)?, binary);
    assert_eq!(
        small.write_token_storage_v1()?,
        [
            b"HDTS\x01\x1c\x0a\x12\x0a\x01a\x12\x0d".as_slice(),
            proto,
            b"\x12\x06\x0a\x01z\x1a\x01\x80",
        ]
        .concat()
    );

    for n in [i32::MIN, -113, -112, 127, 128, i32::MAX] {
        let mut data = Vec::new();
        write_vint(n, &mut data);
        let mut input = data.as_slice();
        assert_eq!(read_vint(&mut input)?, n);
        assert!(input.is_empty());
    }
    let mut all = credentials();
    all.add_token("专用别名", token("RENÈW", "文件系统"));
    all.add_secret_key("private-key-name", vec![0xab; 16_385]);
    let v0 = all.write_token_storage_v0()?;
    let v1 = all.write_token_storage_v1()?;
    for bytes in [&v0, &v1] {
        let parsed = HadoopCredentials::read_token_storage(bytes)?;
        assert_eq!(parsed, all);
        assert_eq!(parsed.write_token_storage_v0()?, v0);
        assert_eq!(parsed.write_token_storage_v1()?, v1);
    }
    let launch = DelegationTokens::try_from(&all)?;
    assert_eq!(launch.0, v0);
    assert_eq!(HadoopCredentials::try_from(&launch)?, all);
    let mut local = HadoopCredentials::new();
    local.add_token("amrm", binary.clone());
    local.add_secret_key("shuffle", [7]);
    local.merge_from(&all);
    assert_eq!(local.get_token("amrm"), Some(&binary));
    assert_eq!(local.get_secret_key("shuffle"), Some([7].as_slice()));
    assert_eq!(local.get_token("专用别名"), all.get_token("专用别名"));
    assert_eq!(
        local.get_secret_key("private-key-name").unwrap().len(),
        16_385
    );
    let secret = all.get_token("专用别名").unwrap();
    let debug = format!(
        "{all:?} {secret:?} {launch:?} {:?}",
        CredentialsProto::from(&all)
    );
    for private in [
        "专用别名",
        "private-key-name",
        "文件系统",
        "test-password",
        "171, 171",
        "72, 68, 84, 83",
    ] {
        assert!(!debug.contains(private));
    }
    Ok(())
}

#[test]
fn hdts_rejects_every_truncated_prefix_bad_counts_types_and_trailing_bytes() -> Result<()> {
    let reject = |bytes: &[u8]| {
        let err = HadoopCredentials::read_token_storage(bytes).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Serialization);
        assert!(!err.message.contains("test-password"));
    };
    let all = credentials();
    for mut bytes in [all.write_token_storage_v0()?, all.write_token_storage_v1()?] {
        for end in 0..bytes.len() {
            reject(&bytes[..end]);
        }
        bytes.push(0);
        reject(&bytes);
    }
    for bytes in [
        b"BAD!\x00\x00\x00".as_slice(),
        b"HDTS\x02\x00",
        b"HDTS\x00\xff",
        b"HDTS\x00\x8c\x7f\xff\xff\xff", // i32::MAX entries, no allocation
        b"HDTS\x00\x01\x01\xff",         // invalid UTF-8 alias
        b"HDTS\x01\x06\x0a\x04\x0a\x00\x12\x00", // token missing required fields
    ] {
        reject(bytes);
    }
    let wrong = CredentialsKVProto {
        alias: "x".into(),
        secret: Some(vec![0]),
        token: None,
    };
    for record in [
        CredentialsProto {
            tokens: vec![wrong.clone()],
            secrets: vec![],
        },
        CredentialsProto {
            tokens: vec![],
            secrets: vec![CredentialsKVProto {
                token: Some(token("AMRM", "rm")),
                ..wrong
            }],
        },
    ] {
        let mut bytes = b"HDTS\x01".to_vec();
        record.encode_delimited(&mut bytes);
        reject(&bytes);
    }
    for bytes in [b"".as_slice(), b"damaged"] {
        let file = TokenFile::create(bytes);
        assert_eq!(
            load_credentials(&file.environment()).unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    Ok(())
}

#[tokio::test]
async fn filtered_hdts_survives_rest_submission_and_native_tm_launch() -> Result<()> {
    let input = credentials();
    let file = TokenFile::create(&input.write_token_storage_v1()?);
    let localized = file.environment();
    let loaded = load_credentials(&localized)?;
    assert_eq!(loaded, input);
    let mut config = Configuration::new();
    config.set(
        YarnConfigOptions::APP_MASTER_TOKEN_SERVICES,
        "hadoopfs;yarn",
    );
    config.set(YarnConfigOptions::STAGING_DIRECTORY, "mem://tokens/staging");
    let options = YarnConfigOptions::from_configuration(&config)?;
    let filtered = launch_credentials(&loaded, &options.app_master_token_services)?;
    assert_eq!(CredentialsProto::from(&filtered).tokens.len(), 2);
    for alias in ["work", "rm"] {
        assert_eq!(filtered.get_token(alias), loaded.get_token(alias));
    }
    for alias in ["archive", "other", "amrm", "node"] {
        assert!(filtered.get_token(alias).is_none());
    }
    assert_eq!(
        filtered.get_secret_key("shuffle"),
        input.get_secret_key("shuffle")
    );
    let missing =
        HrpcAuthConfig::from_credentials(&loaded, "private-alias", SaslQop::Auth).unwrap_err();
    assert_eq!(missing.code(), ErrorCode::Config);
    assert!(!missing.message.contains("private-alias"));

    // Capture the descriptor's actual submission once, then use that same context for
    // the HTTP serialization and the AM driver, including the staged configuration.
    let tokens = DelegationTokens::try_from(&filtered)?;
    let registry = Arc::new(FileSystemRegistry::new());
    let capture = Arc::new(MockYarnClient::new());
    let descriptor =
        YarnClusterDescriptor::new(options.clone(), capture.clone(), registry.clone())?
            .with_tokens(tokens.clone());
    let session = descriptor.deploy_session_cluster().await?;
    let app = session.application_id;
    let submission = capture.submission_context(app)?;
    assert_eq!(submission.am_container.tokens, tokens);
    let resource = &submission.am_container.local_resources["config.yaml"];
    let (fs, path) = registry.resolve(&resource.remote_path)?;
    let staged: serde_json::Value = serde_json::from_slice(&fs.read(&path)?).unwrap();
    assert_eq!(
        staged[YarnConfigOptions::APP_MASTER_TOKEN_SERVICES],
        json!(["hadoopfs", "yarn"])
    );
    assert!(!staged.to_string().contains(&base64(&tokens.0)));
    let rest = Rm::bind(Mode::Http).await;
    let factory = DefaultYarnResourceManagerClientFactory::new(rest.config())?;
    let client = factory.create_yarn_client();
    let ([request], result) = exchange(
        rest.serve([ok("{}")]),
        client.submit_application(submission.clone()),
    )
    .await;
    result?;
    assert_eq!(request.line, "POST /ws/v1/cluster/apps HTTP/1.1");
    let body = request.json();
    let am = &body["am-container-spec"];
    assert_eq!(
        am["credentials"]["secrets"]["entry"],
        json!([{"key":"flink.tokens","value":base64(&tokens.0)}])
    );
    assert!(!am["environment"]
        .to_string()
        .contains(&localized[TOKEN_LOCATION]));
    assert!(request.header("X-Hadoop-Delegation-Token").is_none());

    let (rm_listener, rm_addr) = listen().await;
    let (nm_listener, nm_addr) = listen().await;
    let server = async {
        let mut rm = Peer::digest(
            rm_listener,
            AMRM,
            loaded.get_token("amrm").unwrap(),
            SaslQop::AuthInt,
            true,
        )
        .await;
        rm.register().await;
        let (call, req) = rm.heartbeat(0).await;
        assert_eq!(req.ask.len(), 1);
        rm.reply(
            call,
            &AllocateResponseProto {
                response_id: Some(1),
                allocated_containers: vec![grant(app, nm_addr, &req.ask[0])],
                ..Default::default()
            },
        )
        .await;
        let mut nm = Peer::digest(
            nm_listener,
            NM,
            loaded.get_token("node").unwrap(),
            SaslQop::AuthConf,
            false,
        )
        .await;
        let (call, tm) = nm.launch().await;
        assert_eq!(tm.tokens.as_deref(), Some(tokens.0.as_slice()));
        let env: std::collections::BTreeMap<_, _> = tm
            .environment
            .iter()
            .map(|kv| (kv.key.as_deref().unwrap(), kv.value.as_deref().unwrap()))
            .collect();
        assert_eq!(env["_APP_ID"], app.to_string());
        assert_eq!(env["CONTAINER_ID"], worker(app).to_string());
        assert!(!env.contains_key(TOKEN_LOCATION));
        assert!(!env.values().any(|v| v.contains(&base64(&tokens.0))));
        nm.reply(
            call,
            &StartContainersResponseProto {
                succeeded_requests: vec![worker(app).try_into().unwrap()],
                ..Default::default()
            },
        )
        .await;
        nm.eof().await;
        rm.eof().await;
    };
    let client = async {
        let (rm, nm) = factory
            .create_native_driver_clients(
                scheduler(rm_addr),
                HrpcAuthConfig::from_credentials(&loaded, "amrm", SaslQop::AuthInt)?,
                HrpcAuthConfig::from_credentials(&loaded, "node", SaslQop::AuthConf)?,
            )
            .await?;
        let mut driver =
            YarnResourceManagerDriver::with_clients(rm, nm, options.clone(), &submission)?;
        driver.initialize(TRACKING).await?;
        driver.request_resource(options.task_manager).await?;
        driver.heartbeat().await?;
        assert_eq!(
            driver.active_containers()[&worker(app)]
                .launch_context
                .tokens,
            tokens
        );
        Ok::<_, rh_common_error::RhError>(())
    };
    exchange(server, client).await.1?;
    session.kill().await
}

#[tokio::test]
async fn static_provider_enforces_expiry_boundary_and_blocks_header_injection() -> Result<()> {
    let target = Rm::bind(Mode::Http).await;
    let expired = lease(true);
    assert!(!expired.is_expired_at(0));
    assert!(expired.is_expired_at(1));
    for (settings, expected) in [
        (expired, ErrorCode::State),
        (
            YarnSecurityConfig {
                delegation_token: Some("token\r\nX-Injected:yes".into()),
                ..Default::default()
            },
            ErrorCode::Config,
        ),
        (
            YarnSecurityConfig {
                spnego_token: Some("Negotiate ticket\r\nX-Injected:yes".into()),
                ..Default::default()
            },
            ErrorCode::Config,
        ),
    ] {
        let provider = Arc::new(StaticDelegationTokenProvider::new(settings));
        assert_eq!(provider.credentials().await.unwrap_err().code(), expected);
        assert_eq!(
            provider
                .webhdfs_config("http://nn.test")
                .await
                .err()
                .expect("invalid credentials accepted by WebHDFS")
                .code(),
            expected
        );
        let client = HttpYarnClient::new(target.config())?.with_token_provider(provider);
        let error = client.list_applications().await.unwrap_err();
        assert_eq!(error.code(), expected);
        assert!(!error.message.contains("X-Injected"));
    }
    target.assert_idle();
    Ok(())
}

#[tokio::test]
async fn concurrent_rm_calls_share_one_acquisition_or_renewal_and_update_webhdfs() -> Result<()> {
    const CALLERS: usize = 12;
    for expired in [true, false] {
        let service = Rm::bind(Mode::Http).await;
        let business = Rm::bind(Mode::Http).await;
        let provider = Arc::new(RenewingDelegationTokenManager::new(
            lease(expired),
            service.config(),
        )?);
        let client = HttpYarnClient::new(business.config())?.with_token_provider(provider.clone());
        let server = async {
            let [refresh] = service
                .serve([ok(
                    r#"{"token":"fresh+/=","expiration-time":4102444800000}"#,
                )])
                .await;
            let requests = business
                .serve::<CALLERS>(std::array::from_fn(|_| ok(r#"{"apps":null}"#)))
                .await;
            (refresh, requests)
        };
        let calls = async {
            let barrier = Arc::new(Barrier::new(CALLERS));
            let mut calls = JoinSet::new();
            for _ in 0..CALLERS {
                let client = client.clone();
                let barrier = barrier.clone();
                calls.spawn(async move {
                    barrier.wait().await;
                    assert!(client.list_applications().await.unwrap().is_empty());
                });
            }
            while let Some(result) = calls.join_next().await {
                result.unwrap();
            }
            provider.webhdfs_config("http://nn.test").await
        };
        let ((refresh, requests), snapshot) = exchange(server, calls).await;
        assert_eq!(
            refresh.header("Authorization"),
            Some("Negotiate service-ticket")
        );
        assert!(refresh.header("X-Hadoop-Delegation-Token").is_none());
        if expired {
            assert_eq!(
                refresh.line,
                "POST /ws/v1/cluster/delegation-token HTTP/1.1"
            );
            assert_eq!(refresh.json(), json!({"renewer":"flink@EXAMPLE.TEST"}));
            assert!(refresh.header("Hadoop-YARN-RM-Delegation-Token").is_none());
        } else {
            assert_eq!(
                refresh.line,
                "POST /ws/v1/cluster/delegation-token/expiration HTTP/1.1"
            );
            assert_eq!(
                refresh.header("Hadoop-YARN-RM-Delegation-Token"),
                Some("current-token")
            );
            assert!(refresh.body.is_empty());
        }
        for req in requests {
            assert_eq!(
                req.line,
                "GET /ws/v1/cluster/apps?delegation=fresh%2B%2F%3D HTTP/1.1"
            );
            assert_eq!(req.header("X-Hadoop-Delegation-Token"), Some("fresh+/="));
            assert_eq!(
                req.header("Authorization"),
                Some("Negotiate service-ticket")
            );
            assert!(req.header("Hadoop-YARN-RM-Delegation-Token").is_none());
        }
        let snapshot = snapshot?;
        assert_eq!(snapshot.delegation_token.as_deref(), Some("fresh+/="));
        assert_eq!(
            snapshot.kerberos_auth_header.as_deref(),
            Some("Negotiate service-ticket")
        );
        service.assert_idle();
        business.assert_idle();
    }
    Ok(())
}

#[tokio::test]
async fn forbidden_renewal_or_replacement_never_forwards_an_expired_token() -> Result<()> {
    for expired in [false, true] {
        let service = Rm::bind(Mode::Http).await;
        let business = Rm::bind(Mode::Http).await;
        let provider = Arc::new(RenewingDelegationTokenManager::new(
            lease(expired),
            service.config(),
        )?);
        let client = HttpYarnClient::new(business.config())?.with_token_provider(provider.clone());
        let call = async {
            if expired {
                // On use, an expired lease must be replaced, never renewed or reused.
                client.list_applications().await.unwrap_err()
            } else {
                provider.renew().await.unwrap_err()
            }
        };
        let ([request], err) = exchange(
            service.serve(["HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n".into()]),
            call,
        )
        .await;
        assert_eq!(err.code(), ErrorCode::Rpc);
        assert!(err.message.contains("HTTP 403"));
        assert!(!err.message.contains("expired-token"));
        assert_eq!(
            request.header("Authorization"),
            Some("Negotiate service-ticket")
        );
        assert!(request.header("X-Hadoop-Delegation-Token").is_none());
        if expired {
            assert_eq!(
                request.line,
                "POST /ws/v1/cluster/delegation-token HTTP/1.1"
            );
            assert!(request.header("Hadoop-YARN-RM-Delegation-Token").is_none());
            assert_eq!(request.json(), json!({"renewer":"flink@EXAMPLE.TEST"}));
        } else {
            assert_eq!(
                request.line,
                "POST /ws/v1/cluster/delegation-token/expiration HTTP/1.1"
            );
            assert_eq!(
                request.header("Hadoop-YARN-RM-Delegation-Token"),
                Some("current-token")
            );
        }
        business.assert_idle();
        service.assert_idle();
    }
    Ok(())
}
