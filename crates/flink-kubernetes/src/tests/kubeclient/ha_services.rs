use super::*;
use LeaderElectionMode::{ConfigMap, Lease};

fn exercise_services(client: Arc<dyn KubernetesClient>, mode: LeaderElectionMode) -> Result<()> {
    let opts = KubernetesConfigOptions {
        lease_duration_ms: 2_000,
        renew_deadline_ms: 1_500,
        ..ha_options()
    };
    let mut a = KubernetesHaServices::new(&opts, client.clone(), "a", mode)?;
    let mut b = KubernetesHaServices::new(&opts, client.clone(), "b", mode)?;
    assert_eq!(a.current_leader()?, None);
    let (won_a, won_b) = std::thread::scope(|scope| {
        let first = scope.spawn(|| a.try_acquire_leadership(1_000));
        let second = scope.spawn(|| b.try_acquire_leadership(1_000));
        (first.join().unwrap(), second.join().unwrap())
    });
    let won_a = won_a?;
    assert_ne!(won_a, won_b?);
    let (mut leader, mut candidate, first, next) = if won_a {
        (a, b, "a", "b")
    } else {
        (b, a, "b", "a")
    };
    assert!(leader.has_leadership(1_001)?);
    assert!(!candidate.has_leadership(1_001)?);
    assert!(!candidate.renew_leadership(1_002)?);
    assert_eq!(candidate.current_leader()?.as_deref(), Some(first));
    assert!(leader.renew_leadership(2_000)?);
    let job = JobID::from_parts(8, 2);
    leader.metadata_store().put_job_graph(job, "plan")?;

    // The original expiry was 3000. Only the renewed expiry permits takeover.
    assert!(!candidate.try_acquire_leadership(3_999)?);
    assert!(candidate.try_acquire_leadership(4_000)?);
    assert!(!leader.release_leadership()?);
    assert!(!leader.has_leadership(4_001)?);
    assert!(candidate.has_leadership(4_001)?);
    assert_eq!(leader.current_leader()?.as_deref(), Some(next));
    candidate.metadata_store().refresh()?;
    assert_eq!(candidate.metadata_store().get_job_graph(job), Some("plan"));
    assert!(candidate.release_leadership()?);
    assert_eq!(leader.current_leader()?, None);
    assert!(leader.try_acquire_leadership(4_002)?);
    assert!(!candidate.has_leadership(4_003)?);
    assert!(leader.has_leadership(4_003)?);
    assert!(!leader.has_leadership(5_502)?);
    assert!(!leader.renew_leadership(5_503)?);
    assert!(candidate.try_acquire_leadership(6_002)?);
    // A competing write with the same holder still invalidates the CAS token.
    let name = "my-ha-stream-42-leader";
    match mode {
        Lease => {
            let lease = client.get_lease(&opts.namespace, name)?.unwrap();
            client.update_lease(lease)?;
        }
        ConfigMap => {
            let map = client.get_config_map(&opts.namespace, name)?.unwrap();
            client.update_config_map(map)?;
        }
    }
    assert!(!candidate.renew_leadership(6_003)?);
    assert!(!candidate.has_leadership(6_004)?);
    assert!(!candidate.release_leadership()?);
    assert!(!leader.try_acquire_leadership(6_005)?);
    Ok(())
}

#[test]
fn memory_services_elect_renew_fail_over_and_share_metadata() -> Result<()> {
    for mode in [Lease, ConfigMap] {
        exercise_services(Arc::new(InMemoryKubernetesClient::new()), mode)?;
    }
    Ok(())
}

struct ApiObject<'a> {
    listener: &'a TcpListener,
    path: String,
    value: Value,
}

impl<'a> ApiObject<'a> {
    fn new(listener: &'a TcpListener, collection: &str, suffix: &str) -> Self {
        Self {
            listener,
            path: format!("{collection}/my-ha-stream-42-{suffix}"),
            value: Value::Null,
        }
    }

    async fn read(&self) -> Result<()> {
        let (socket, _) = request(self.listener, "GET", &self.path).await?;
        let status = if self.value.is_null() { 404 } else { 200 };
        respond(socket, status, &self.value).await
    }

    async fn create(&mut self, socket: TcpStream, mut body: Value, uid: &str) -> Result<()> {
        assert!(self
            .path
            .ends_with(body["metadata"]["name"].as_str().unwrap()));
        assert!(body["metadata"]["resourceVersion"].is_null());
        body["metadata"]["uid"] = json!(uid);
        body["metadata"]["resourceVersion"] = json!("v1");
        self.value = body;
        respond(socket, 201, &self.value).await
    }

    async fn update(&mut self, version: &str) -> Result<()> {
        let (socket, mut body) = request(self.listener, "PUT", &self.path).await?;
        for key in ["uid", "resourceVersion"] {
            assert_eq!(body["metadata"][key], self.value["metadata"][key]);
        }
        body["metadata"]["resourceVersion"] = json!(version);
        self.value = body;
        respond(socket, 200, &self.value).await
    }
}

async fn serve_election(listener: &TcpListener, mode: LeaderElectionMode) -> Result<()> {
    let maps = "/api/v1/namespaces/analytics/configmaps";
    let collection = match mode {
        Lease => "/apis/coordination.k8s.io/v1/namespaces/analytics/leases",
        ConfigMap => maps,
    };
    let mut metadata = ApiObject::new(listener, maps, "metadata");
    metadata.read().await?;
    let (socket, body) = request(listener, "POST", maps).await?;
    metadata.create(socket, body, "metadata").await?;
    metadata.read().await?;
    let mut election = ApiObject::new(listener, collection, "leader");
    election.read().await?;

    // Force both candidates to observe the same absence and to POST before
    // either can observe the winner. Exactly one write can succeed.
    let (a, _) = request(listener, "GET", &election.path).await?;
    let (b, _) = request(listener, "GET", &election.path).await?;
    for socket in [a, b] {
        respond(socket, 404, &json!({})).await?;
    }
    let (winner, body) = request(listener, "POST", collection).await?;
    let (loser, other) = request(listener, "POST", collection).await?;
    let holder = |value: &Value| match mode {
        Lease => value["spec"]["holderIdentity"].clone(),
        ConfigMap => value["metadata"]["annotations"][LEADER_ANNOTATION].clone(),
    };
    assert_ne!(holder(&body), holder(&other));
    election.create(winner, body, "leader").await?;
    respond(loser, 409, &json!({"reason":"AlreadyExists"})).await?;
    election.read().await?; // has_leadership
    election.read().await?; // current_leader
    election.update("renewed").await?;
    metadata.update("saved").await?;
    election.read().await?; // still held at 3999
    election.read().await?; // expired at 4000
    election.update("takeover").await?;
    assert_eq!(holder(&election.value), holder(&other));
    let (stale, body) = request(listener, "PUT", &election.path).await?;
    assert_eq!(body["metadata"]["resourceVersion"], "renewed");
    respond(stale, 409, &json!({"reason":"Conflict"})).await?;
    election.read().await?;
    election.read().await?;
    metadata.read().await?;
    election.update("released").await?;
    assert!(holder(&election.value).is_null());
    election.read().await?;
    election.read().await?;
    election.update("handoff").await?;
    election.read().await?;
    election.read().await?;
    election.update("next-term").await?;
    election.read().await?;
    election.update("competing-write").await?;
    let (stale, body) = request(listener, "PUT", &election.path).await?;
    assert_eq!(body["metadata"]["resourceVersion"], "next-term");
    respond(stale, 409, &json!({"reason":"Conflict"})).await?;
    election.read().await
}

#[tokio::test]
async fn http_services_cede_on_409_and_handoff_by_expiry_or_release() -> Result<()> {
    for mode in [Lease, ConfigMap] {
        let (listener, config) = bind().await?;
        let client = Arc::new(HttpKubeClient::new(config)?);
        let run = async move {
            tokio::task::spawn_blocking(move || exercise_services(client, mode))
                .await
                .unwrap()
        };
        timeout(LIMIT, async {
            tokio::try_join!(serve_election(&listener, mode), run)
        })
        .await
        .unwrap()?;
    }
    Ok(())
}
