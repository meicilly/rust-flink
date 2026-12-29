use super::*;
use watch::{chunk, chunked};

const LARGE: WorkerSpec = WorkerSpec {
    cpu: 2.5,
    memory_mb: 4096,
    slots: 3,
};

async fn replacement(
    driver: &mut AsyncKubernetesResourceManagerDriver,
    old: &Pod,
    jm: &Deployment,
    index: u64,
    worker: WorkerSpec,
) -> Result<Pod> {
    let event = timeout(LIMIT, driver.next_replacement())
        .await
        .unwrap()?
        .unwrap();
    assert_eq!(event.previous_worker_id, old.metadata.name);
    assert_eq!(Some(event.previous_uid), old.metadata.uid);
    let pod = event.replacement;
    assert!(pod.metadata.uid.is_some());
    assert_ne!(pod.metadata.uid, old.metadata.uid);
    let expected = build_taskmanager_pod(&options(), jm, 1, index, worker)?;
    assert_eq!(pod.metadata.name, expected.metadata.name);
    assert_eq!(pod.metadata.owner_references, [jm.owner_reference()?]);
    assert_eq!(pod.spec, expected.spec);
    Ok(pod)
}

#[tokio::test]
async fn memory_replaces_each_lost_worker_once_and_respects_release() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let jm = deploy(&opts, &client)?.jm_deployment;
    let default = WorkerSpec::from(&opts);
    let mut driver =
        KubernetesResourceManagerDriver::from_flink_kube_client(opts.clone(), client.clone())
            .await?;
    let handle = driver.watch_handle();
    let first = driver.request_resource(LARGE).await?;
    let second = driver.request_resource(default).await?;
    let ns = &opts.namespace;
    assert_eq!(
        client.get_pod(ns, &first.metadata.name)?.as_ref(),
        Some(&first)
    );
    client.simulate_pod_failure(ns, &first.metadata.name)?;
    let third = replacement(&mut driver, &first, &jm, 3, LARGE).await?;
    assert!(client.get_pod(ns, &first.metadata.name)?.is_none());
    // The driver's DELETE for the failure is queued ahead of this deletion.
    client.delete_pod(ns, &second.metadata.name)?;
    let fourth = replacement(&mut driver, &second, &jm, 4, default).await?;
    driver.release_resource(&third.metadata.name).await?;
    driver.release_resource(&third.metadata.name).await?;
    let mut finished = fourth.clone();
    finished.status = Some(PodStatus {
        phase: PodPhase::Succeeded,
    });
    client.update_pod(finished)?;
    let last = replacement(&mut driver, &fourth, &jm, 5, default).await?;
    assert_eq!(client.list_pods(ns, &Labels::new())?, vec![last]);

    let mut foreign = build_taskmanager_pod(&opts, &jm, 2, 1, default)?;
    foreign.metadata.owner_references[0].uid = "unrelated".into();
    let foreign = client.create_pod(foreign)?;
    client.create_pod(build_taskmanager_pod(&opts, &jm, 2, 2, LARGE)?)?;
    // Pin cleanup to the original Deployment even after a same-name redeploy.
    client.delete_deployment(ns, &opts.cluster_id)?;
    let new_jm = client.create_deployment(build_jobmanager_manifest(&opts, None)?.deployment)?;
    let other = client.create_pod(build_taskmanager_pod(&opts, &new_jm, 3, 1, LARGE)?)?;
    assert_eq!(
        driver.request_resource(LARGE).await.unwrap_err().code,
        ErrorCode::Fencing
    );
    driver.shutdown_and_cleanup().await?;
    assert!(handle.is_closed());
    assert!(driver.next_replacement().await?.is_none());
    assert!(driver.request_resource(default).await.is_err());
    assert_eq!(client.list_pods(ns, &Labels::new())?, vec![foreign, other]);
    Ok(())
}

#[tokio::test]
async fn memory_watch_preserves_a_reused_name_and_closes_on_drop() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let jm = deploy(&options(), &client)?.jm_deployment;
    let mut driver =
        KubernetesResourceManagerDriver::from_flink_kube_client(options(), client.clone()).await?;
    let old = driver.request_resource(LARGE).await?;
    let name = &old.metadata.name;
    // Both mutations precede the next poll of the current-thread watch task.
    client.delete_pod("analytics", name)?;
    let reused = client.create_pod(old.clone())?;
    assert_ne!(old.metadata.uid, reused.metadata.uid);
    let new = replacement(&mut driver, &old, &jm, 2, LARGE).await?;
    assert_eq!(client.get_pod("analytics", name)?, Some(reused));
    let handle = driver.watch_handle();
    drop(driver);
    assert!(handle.is_closed());
    assert_eq!(client.get_pod("analytics", &new.metadata.name)?, Some(new));
    Ok(())
}

const DEPLOYMENT: &str = "/apis/apps/v1/namespaces/analytics/deployments/stream-42";
const PODS: &str = "/api/v1/namespaces/analytics/pods";
const SELECTOR: &str =
    "labelSelector=app%3Dstream-42%2Ccomponent%3Dtaskmanager%2Ctype%3Dflink-native-kubernetes";

async fn get(listener: &TcpListener, path: &str, value: Value) -> Result<()> {
    let (socket, _) = request(listener, "GET", path).await?;
    respond(socket, if value.is_null() { 404 } else { 200 }, &value).await
}

async fn create(listener: &TcpListener, jm: &Deployment, index: u64) -> Result<Pod> {
    get(listener, DEPLOYMENT, json!(jm)).await?;
    let (socket, body) = request(listener, "POST", PODS).await?;
    let mut pod = build_taskmanager_pod(&options(), jm, 1, index, LARGE)?;
    assert_eq!(body, json!(pod));
    pod.metadata.uid = Some(format!("worker-{index}"));
    pod.metadata.resource_version = Some(format!("v{index}"));
    respond(socket, 201, &json!(pod)).await?;
    Ok(pod)
}

async fn delete(listener: &TcpListener, pod: &Pod) -> Result<()> {
    let item = format!("{PODS}/{}", pod.metadata.name);
    get(listener, &item, json!(pod)).await?;
    let (socket, _) = request(listener, "DELETE", &item).await?;
    respond(socket, 200, &json!({})).await
}

async fn watching() -> Result<(
    TcpListener,
    Deployment,
    AsyncKubernetesResourceManagerDriver,
    TcpStream,
)> {
    let (listener, config) = bind().await?;
    let client = Arc::new(HttpKubeClient::new(config)?);
    let mut jm = build_jobmanager_manifest(&options(), None)?.deployment;
    jm.metadata.uid = Some("deployment-uid".into());
    let init = async {
        get(&listener, DEPLOYMENT, json!(jm)).await?;
        get(
            &listener,
            &format!("{PODS}?{SELECTOR}"),
            json!({"items":[]}),
        )
        .await
    };
    let (driver, ()) = tokio::try_join!(
        KubernetesResourceManagerDriver::from_flink_kube_client(options(), client),
        init,
    )?;
    let path = format!("{PODS}?watch=true&resourceVersion=&{SELECTOR}");
    let stream = chunked(&listener, &path).await?;
    Ok((listener, jm, driver, stream))
}

#[tokio::test]
async fn http_watch_replaces_without_polling_and_closes_before_owner_cleanup() -> Result<()> {
    timeout(LIMIT, async {
        let (listener, jm, mut driver, mut stream) = watching().await?;
        let list = format!("{PODS}?{SELECTOR}");
        let (first, persisted) =
            tokio::try_join!(driver.request_resource(LARGE), create(&listener, &jm, 1),)?;
        assert_eq!(first, persisted);
        let mut failed = first.clone();
        failed.status = Some(PodStatus {
            phase: PodPhase::Failed,
        });
        let mut running = first.clone();
        running.status = Some(PodStatus {
            phase: PodPhase::Running,
        });
        let records = [
            WatchEvent::Added(first.clone()),
            WatchEvent::Modified(running),
            WatchEvent::Modified(failed.clone()),
            WatchEvent::Modified(failed.clone()),
            WatchEvent::Deleted(failed.clone()),
        ];
        for record in records {
            chunk(&mut stream, format!("{}\n", json!(record)).as_bytes()).await?;
        }
        // The watch stays open. Observe both POSTs before draining any events.
        delete(&listener, &failed).await?;
        let second = create(&listener, &jm, 2).await?;
        let deleted = json!(WatchEvent::Deleted(second.clone()));
        chunk(&mut stream, format!("{deleted}\n{deleted}\n").as_bytes()).await?;
        get(
            &listener,
            &format!("{PODS}/{}", second.metadata.name),
            Value::Null,
        )
        .await?;
        let third = create(&listener, &jm, 3).await?;
        assert_eq!(
            replacement(&mut driver, &first, &jm, 2, LARGE).await?,
            second
        );
        assert_eq!(
            replacement(&mut driver, &second, &jm, 3, LARGE).await?,
            third
        );

        let mut orphan = third.clone();
        orphan.metadata.name = "previous-worker".into();
        orphan.metadata.uid = Some("previous-uid".into());
        let mut foreign = third.clone();
        foreign.metadata.name = "external".into();
        foreign.metadata.owner_references.clear();
        let mut neighbor = third.clone();
        neighbor.metadata.name = "neighbor".into();
        neighbor
            .metadata
            .labels
            .insert("app".into(), "other".into());
        let mut stale = third.clone();
        stale.metadata.name = "name-reused".into();
        stale.metadata.uid = Some("stale".into());
        let cleanup = async {
            assert_eq!(stream.read(&mut [0]).await?, 0, "idle watch was not closed");
            get(
                &listener,
                &list,
                json!({"items":[foreign, neighbor, third, stale, orphan]}),
            )
            .await?;
            delete(&listener, &third).await?;
            stale.metadata.uid = Some("new-uid".into());
            get(&listener, &format!("{PODS}/name-reused"), json!(stale)).await?;
            delete(&listener, &orphan).await
        };
        tokio::try_join!(driver.shutdown_and_cleanup(), cleanup)?;
        assert!(driver.watch_handle().is_closed());
        assert!(driver.next_replacement().await?.is_none());
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn http_stale_uid_and_lost_post_response_do_not_trigger_extra_replacements() -> Result<()> {
    timeout(LIMIT, async {
        let (listener, jm, mut driver, mut stream) = watching().await?;
        let (first, _) =
            tokio::try_join!(driver.request_resource(LARGE), create(&listener, &jm, 1))?;
        let (mut second, _) =
            tokio::try_join!(driver.request_resource(LARGE), create(&listener, &jm, 2))?;
        let mut stale = first.clone();
        stale.metadata.uid = Some("old-incarnation".into());
        second.status = Some(PodStatus {
            phase: PodPhase::Succeeded,
        });
        for event in [
            WatchEvent::Deleted(stale),
            WatchEvent::Added(second.clone()),
            WatchEvent::Deleted(second.clone()),
            WatchEvent::Deleted(first.clone()),
        ] {
            chunk(&mut stream, format!("{}\n", json!(event)).as_bytes()).await?;
        }
        delete(&listener, &second).await?;
        get(&listener, DEPLOYMENT, json!(jm)).await?;
        let (socket, body) = request(&listener, "POST", PODS).await?;
        assert_eq!(body["metadata"]["name"], "stream-42-taskmanager-1-3");
        drop(socket);
        assert_eq!(
            driver.next_replacement().await.unwrap_err().code,
            ErrorCode::Network
        );
        // The next operation must concern the first worker. Replaying the
        // loss of the second worker could create two Pods for one slot.
        get(
            &listener,
            &format!("{PODS}/{}", first.metadata.name),
            Value::Null,
        )
        .await?;
        let fourth = create(&listener, &jm, 4).await?;
        assert_eq!(
            replacement(&mut driver, &first, &jm, 4, LARGE).await?,
            fourth
        );
        Ok(())
    })
    .await
    .unwrap()
}
