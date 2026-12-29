//! Verified RM REST v1, client authentication and credential-aware HA redirects.
use flink_yarn::{
    ApplicationId, ApplicationSubmissionContextBuilder, ContainerLaunchContextBuilder,
    DefaultYarnResourceManagerClientFactory, HttpYarnClient, RenewingDelegationTokenManager,
    ResourceSpec, YarnApplicationState, YarnClient, YarnSecurityConfig, YarnTlsConfig,
};
use flink_yarn_tests::{exchange, tls_harness::*, token_harness::RotatingProvider};
use rh_common_error::{ErrorCode, Result};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn custom_ca_and_sni_override_cover_chunked_rm_rest_lifecycle() -> Result<()> {
    let rm = Rm::bind(Mode::Https).await;
    let client = HttpYarnClient::new(rm.config())?.with_tls(tls())?;
    let app = json!({
        "id": "application_42_0017", "name": "analytics", "queue": "batch",
        "state": "RUNNING", "currentAppAttemptId": "appattempt_42_0017_000002",
        "trackingUrl": "https://am.test/"
    });
    let replies = [
        chunked(r#"{"application-id":"application_42_0017"}"#),
        ok("{}"),
        chunked(&json!({"app":app}).to_string()),
        chunked(&json!({"apps":{"app":[app]}}).to_string()),
        chunked(
            r#"{"scheduler":{"schedulerInfo":{"queues":{"queue":[{"queueName":"root.batch","absoluteCapacity":25,"resourcesUsed":{"memory":1024,"vCores":1}}]}}}}"#,
        ),
        ok(r#"{"clusterMetrics":{"totalMB":16384,"totalVirtualCores":16}}"#),
        ok("{}"),
    ];
    let calls = async {
        let id = client.create_application().await?;
        assert_eq!(id, ApplicationId::new(42, 17));
        let launch = ContainerLaunchContextBuilder::new("./am")
            .env("FLINK_HOME", "/opt/flink")
            .build()?;
        let submission =
            ApplicationSubmissionContextBuilder::new(id, ResourceSpec::new(2048, 2), launch)
                .name("analytics")
                .queue("batch")
                .build()?;
        client.submit_application(submission).await?;
        let report = client.get_application_report(id).await?;
        assert_eq!(report.state, YarnApplicationState::Running);
        assert_eq!(report.attempt, 2);
        assert_eq!(report.tracking_url.as_deref(), Some("https://am.test/"));
        assert_eq!(client.list_applications().await?, [report]);
        let queue = client.get_queue_info("batch").await?;
        assert_eq!(queue.capacity, ResourceSpec::new(4096, 4));
        assert_eq!(queue.available, ResourceSpec::new(3072, 3));
        client.kill_application(id).await
    };
    let (requests, result) = exchange(rm.serve(replies), calls).await;
    result?;
    for (req, route) in requests.iter().zip([
        "POST /ws/v1/cluster/apps/new-application",
        "POST /ws/v1/cluster/apps",
        "GET /ws/v1/cluster/apps/application_42_0017",
        "GET /ws/v1/cluster/apps",
        "GET /ws/v1/cluster/scheduler",
        "GET /ws/v1/cluster/metrics",
        "PUT /ws/v1/cluster/apps/application_42_0017/state",
    ]) {
        assert_eq!(req.line, format!("{route} HTTP/1.1"));
    }
    let body = requests[1].json();
    assert_eq!(body["application-id"], "application_42_0017");
    assert_eq!(body["application-name"], "analytics");
    assert_eq!(body["queue"], "batch");
    assert_eq!(body["resource"], json!({"memory":2048, "vCores":2}));
    assert_eq!(body["am-container-spec"]["commands"]["command"], "./am");
    assert_eq!(requests[6].json(), json!({"state":"KILLED"}));
    Ok(())
}

#[tokio::test]
async fn mutual_tls_authenticates_both_rm_and_renewal_requests() -> Result<()> {
    let rm = Rm::bind(Mode::Mutual).await;
    let identity = identity();
    let debug = format!("{identity:?}");
    assert!(!debug.contains("PRIVATE KEY") && !debug.contains("CERTIFICATE"));
    let client = DefaultYarnResourceManagerClientFactory::new(rm.config())?
        .with_tls(identity.clone())?
        .create_yarn_client();
    let manager = RenewingDelegationTokenManager::new_with_tls(
        YarnSecurityConfig {
            spnego_token: Some("ticket".into()),
            delegation_token: Some("current".into()),
            ..Default::default()
        },
        rm.config(),
        identity,
    )?;
    let calls = async {
        assert!(client.list_applications().await.unwrap().is_empty());
        manager.renew().await
    };
    let ([apps, renewal], updated) = exchange(
        rm.serve([
            ok(r#"{"apps":null}"#),
            ok(r#"{"expiration-time":4102444800000}"#),
        ]),
        calls,
    )
    .await;
    let updated = updated?;
    assert_eq!(updated.token_expiry_ms, Some(4_102_444_800_000));
    assert_eq!(updated.delegation_token.as_deref(), Some("current"));
    assert_eq!(apps.line, "GET /ws/v1/cluster/apps HTTP/1.1");
    assert_eq!(
        renewal.line,
        "POST /ws/v1/cluster/delegation-token/expiration HTTP/1.1"
    );
    assert_eq!(renewal.header("Authorization"), Some("Negotiate ticket"));
    assert_eq!(
        renewal.header("Hadoop-YARN-RM-Delegation-Token"),
        Some("current")
    );
    Ok(())
}

#[tokio::test]
async fn ha_redirect_replays_put_with_fresh_auth_and_no_stale_query_token() -> Result<()> {
    let standby = Rm::bind(Mode::Https).await;
    let active = Rm::bind(Mode::Https).await;
    let mut config = standby.config();
    config.rm_endpoints.push(active.url());
    let client = DefaultYarnResourceManagerClientFactory::new(config)?
        .with_tls(tls())?
        .with_token_provider(Arc::new(RotatingProvider::default()))
        .create_yarn_client();
    let path = "/ws/v1/cluster/apps/application_42_0017/state";
    let location = format!(
        "{}{path}?ha=1&delegation=old&delegation=stale",
        active.url()
    );
    let servers = async {
        let [first] = standby.serve([redirect(&location)]).await;
        let [second] = active.serve([ok("{}")]).await;
        [first, second]
    };
    let (requests, result) =
        exchange(servers, client.kill_application(ApplicationId::new(42, 17))).await;
    result?;
    assert_eq!(requests[0].body, requests[1].body);
    assert_eq!(requests[0].json(), json!({"state":"KILLED"}));
    for (i, req) in requests.iter().enumerate() {
        let query = if i == 0 { "" } else { "ha=1&" };
        assert_eq!(
            req.line,
            format!("PUT {path}?{query}delegation=dt{i}%2B%2F%3D HTTP/1.1")
        );
        assert_eq!(
            req.header("Authorization").unwrap(),
            format!("Negotiate ticket{i}")
        );
        assert_eq!(
            req.header("X-Hadoop-Delegation-Token").unwrap(),
            format!("dt{i}+/=")
        );
    }
    Ok(())
}

#[tokio::test]
async fn tls_rejects_unknown_issuers_wrong_name_and_invalid_client_identity() -> Result<()> {
    let wrong_ca = YarnTlsConfig {
        ca_pem: Some(UNRELATED_CA.to_vec()),
        ..tls()
    };
    let wrong_name = YarnTlsConfig {
        server_name: None,
        ..tls()
    };
    for (mode, settings) in [
        (Mode::Https, wrong_ca),
        (Mode::Https, wrong_name),
        (Mode::Mutual, tls()),
        (Mode::UnrelatedClientCa, identity()),
    ] {
        let rm = Rm::bind(mode).await;
        let client = HttpYarnClient::new(rm.config())?.with_tls(settings)?;
        let (rejection, result) = exchange(rm.reject_handshake(), client.list_applications()).await;
        let error = result.unwrap_err();
        assert_eq!(error.code(), ErrorCode::Network);
        assert!(!error.message.contains("timeout"));
        let cause = rejection
            .get_ref()
            .and_then(|e| e.downcast_ref::<rustls::Error>());
        match mode {
            Mode::Mutual => assert!(
                matches!(cause, Some(rustls::Error::NoCertificatesPresented)),
                "{rejection:?}"
            ),
            Mode::UnrelatedClientCa => assert!(
                matches!(
                    cause,
                    Some(rustls::Error::InvalidCertificate(
                        rustls::CertificateError::UnknownIssuer
                    ))
                ),
                "{rejection:?}"
            ),
            _ => {}
        }
    }
    let rm = Rm::bind(Mode::Mutual).await;
    for key in [None, Some(SERVER_KEY.to_vec())] {
        let invalid = YarnTlsConfig {
            client_certificate_pem: Some(CLIENT_CERT.to_vec()),
            client_key_pem: key,
            ..tls()
        };
        let err = HttpYarnClient::new(rm.config())?
            .with_tls(invalid)
            .err()
            .unwrap();
        assert_eq!(err.code(), ErrorCode::Config);
    }
    rm.assert_idle();
    Ok(())
}

#[tokio::test]
async fn downgrade_and_unconfigured_origins_are_blocked_before_connecting() -> Result<()> {
    for (mode, reason) in [
        (Mode::Http, "HTTPS to HTTP"),
        (Mode::Https, "unconfigured YARN redirect"),
    ] {
        let standby = Rm::bind(Mode::Mutual).await;
        let target = Rm::bind(mode).await;
        let mut config = standby.config();
        if mode == Mode::Http {
            config.rm_endpoints.push(target.url());
        }
        let client = HttpYarnClient::new(config)?
            .with_tls(identity())?
            .with_token_provider(Arc::new(RotatingProvider::default()));
        let location = format!("{}/ws/v1/cluster/apps", target.url());
        let ([request], result) = exchange(
            standby.serve([redirect(&location)]),
            client.list_applications(),
        )
        .await;
        assert_eq!(request.header("X-Hadoop-Delegation-Token"), Some("dt0+/="));
        let err = result.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Rpc);
        assert!(err.message.contains(reason), "{err}");
        target.assert_idle();
    }
    Ok(())
}
