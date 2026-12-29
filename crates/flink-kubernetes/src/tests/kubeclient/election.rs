use super::*;
use LeaderElectionMode::{ConfigMap, Lease};

fn election_options() -> KubernetesConfigOptions {
    KubernetesConfigOptions {
        lease_duration_ms: 2_000,
        renew_deadline_ms: 1_500,
        ..ha_options()
    }
}

#[test]
fn lease_renew_expire_takeover_and_cas_loss() -> Result<()> {
    let options = election_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let contender = |name| KubernetesLeaderElector::new(&options, client.clone(), name, Lease);
    let mut a = contender("a")?;
    let mut b = contender("b")?;
    let name = a.resource_name().to_owned();
    let read = || client.get_lease("analytics", &name).map(Option::unwrap);
    let now = 1_709_164_799_123; // 2024-02-28 23:59:59.123 UTC
    assert!(a.try_acquire(now)?);
    let initial = read()?;
    assert_eq!(
        initial.spec.acquire_time.as_deref(),
        Some("2024-02-28T23:59:59.123000Z")
    );
    assert_eq!(initial.spec.lease_duration_seconds, Some(2));
    assert_eq!(initial.spec.lease_transitions, Some(0));
    assert!(!contender("a")?.try_acquire(now + 1)?);
    assert!(!b.try_acquire(now + 500)?);
    assert!(a.renew(now + 1000)?);
    let renewed = read()?;
    assert_ne!(
        initial.metadata.resource_version,
        renewed.metadata.resource_version
    );
    assert_eq!(initial.spec.acquire_time, renewed.spec.acquire_time);
    assert_eq!(
        renewed.spec.renew_time.as_deref(),
        Some("2024-02-29T00:00:00.123000Z")
    );
    assert!(a.has_leadership(now + 2499)?);
    assert!(!a.has_leadership(now + 2500)?);
    assert!(!a.renew(now + 2500)?);
    assert!(!b.try_acquire(now + 2999)?);
    assert!(b.try_acquire(now + 3000)?);
    let next = read()?;
    assert_eq!(next.spec.holder_identity.as_deref(), Some("b"));
    assert_eq!(next.spec.lease_transitions, Some(1));
    assert_eq!(next.metadata.uid, renewed.metadata.uid);
    client.update_lease(next)?;
    assert!(!b.renew(now + 3001)?);
    assert!(!b.has_leadership(now + 3001)?);
    assert!(!b.release()?);
    assert!(a.try_acquire(now + 5000)?);
    assert!(a.release()?);
    assert!(b.try_acquire(now + 5001)?);
    assert!(b.has_leadership(now + 5002)?);
    Ok(())
}

#[test]
fn config_map_elector_preserves_ha_format_and_cedes_on_conflict() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let options = ha_options();
    let mut a = KubernetesLeaderElector::new(&options, client.clone(), "a", ConfigMap)?;
    let mut b = KubernetesLeaderElector::new(&options, client.clone(), "b", ConfigMap)?;
    assert!(a.try_acquire(100)?);
    assert!(a.renew(150)?);
    assert!(!b.try_acquire(249)?);
    assert!(b.try_acquire(250)?);
    assert!(!a.release()?);
    let map = client
        .get_config_map("analytics", a.resource_name())?
        .unwrap();
    assert_eq!(map.metadata.annotations[LEADER_ANNOTATION], "b");
    assert_eq!(map.spec.data[LEASE_EXPIRY_KEY], "350");
    client.update_config_map(map)?;
    assert!(!b.renew(260)?);
    assert!(!b.has_leadership(261)?);
    Ok(())
}

#[test]
fn malformed_time_fails_closed_and_foreign_microseconds_round_up() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut contender =
        KubernetesLeaderElector::new(&election_options(), client.clone(), "b", Lease)?;
    let mut lease = lease();
    lease.metadata.name = contender.resource_name().into();
    lease.spec.renew_time = Some("2023-02-29T00:00:00Z".into());
    let mut lease = client.create_lease(lease)?;
    assert!(contender.try_acquire(0).is_err());
    lease.spec.renew_time = Some("1970-01-01T01:00:00.000001+01:00".into());
    client.update_lease(lease)?;
    assert!(!contender.try_acquire(10_000)?);
    assert!(contender.try_acquire(10_001)?);
    Ok(())
}

#[tokio::test]
async fn concurrent_http_contenders_back_off_on_create_and_renew_conflicts() -> Result<()> {
    let (listener, config) = bind().await?;
    let client = Arc::new(HttpKubeClient::new(config)?);
    let collection = "/apis/coordination.k8s.io/v1/namespaces/analytics/leases";
    let item = format!("{collection}/my-ha-stream-42-leader");
    let server = async {
        // Hold both reads until the contenders are racing on the same absence.
        let (first, _) = request(&listener, "GET", &item).await?;
        let (second, _) = request(&listener, "GET", &item).await?;
        for socket in [first, second] {
            respond(socket, 404, &json!({})).await?;
        }
        let (winner, mut persisted) = request(&listener, "POST", collection).await?;
        let (loser, other) = request(&listener, "POST", collection).await?;
        assert_ne!(
            persisted["spec"]["holderIdentity"],
            other["spec"]["holderIdentity"]
        );
        persisted["metadata"]["resourceVersion"] = json!("won");
        persisted["metadata"]["uid"] = json!("uid");
        respond(winner, 201, &persisted).await?;
        respond(loser, 409, &json!({"code":409})).await?;
        let (renewal, body) = request(&listener, "PUT", &item).await?;
        assert_eq!(body["metadata"]["resourceVersion"], "won");
        assert_eq!(
            body["spec"]["holderIdentity"],
            persisted["spec"]["holderIdentity"]
        );
        respond(renewal, 409, &json!({"reason":"Conflict"})).await?;
        Ok::<_, rh_common_error::RhError>(())
    };
    let run = |name: &'static str| {
        let client = client.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                let mut candidate =
                    KubernetesLeaderElector::new(&election_options(), client, name, Lease)?;
                let won = candidate.try_acquire(10)?;
                assert!(!candidate.renew(20)?);
                assert!(!candidate.renew(30)?);
                assert!(!candidate.release()?);
                Ok(won)
            })
            .await
            .unwrap()
        }
    };
    let (_, a, b) = timeout(LIMIT, async {
        tokio::try_join!(server, run("a"), run("b"))
    })
    .await
    .unwrap()?;
    assert_ne!(a, b);
    Ok(())
}

#[tokio::test]
async fn config_map_create_conflict_ends_the_attempt_without_another_read() -> Result<()> {
    let (listener, config) = bind().await?;
    let client = Arc::new(HttpKubeClient::new(config)?);
    let server = async move {
        let collection = "/api/v1/namespaces/analytics/configmaps";
        let item = format!("{collection}/my-ha-stream-42-leader");
        let (socket, _) = request(&listener, "GET", &item).await?;
        respond(socket, 404, &json!({})).await?;
        let (socket, body) = request(&listener, "POST", collection).await?;
        assert_eq!(body["metadata"]["annotations"][LEADER_ANNOTATION], "jm");
        assert_eq!(body["data"][LEASE_EXPIRY_KEY], "110");
        respond(socket, 409, &json!({"reason":"AlreadyExists"})).await
    };
    let contender = async {
        tokio::task::spawn_blocking(move || {
            let mut election =
                KubernetesLeaderElector::new(&ha_options(), client, "jm", ConfigMap)?;
            assert!(!election.try_acquire(10)?);
            assert!(!election.renew(20)?);
            assert!(!election.has_leadership(30)?);
            Ok(())
        })
        .await
        .unwrap()
    };
    timeout(LIMIT, async { tokio::try_join!(server, contender) })
        .await
        .unwrap()?;
    Ok(())
}
