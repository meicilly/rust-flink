use super::*;

#[test]
fn config_map_cas_rejects_missing_stale_and_recreated_versions() -> Result<()> {
    let client = InMemoryKubernetesClient::new();
    let initial = build_jobmanager_manifest(&options(), None)?.config_map;
    let first = client.create_config_map(initial.clone())?;
    assert!(client.create_config_map(initial.clone()).is_err());
    let mut update = first.clone();
    update.spec.data.insert("key".into(), "new".into());
    let current = client.update_config_map(update)?;
    assert_ne!(
        first.metadata.resource_version,
        current.metadata.resource_version
    );
    assert_eq!(first.metadata.uid, current.metadata.uid);
    let mut no_version = current.clone();
    no_version.metadata.resource_version = None;
    for stale in [first, no_version] {
        assert_eq!(
            client.update_config_map(stale).unwrap_err().code,
            ErrorCode::Fencing
        );
    }
    let name = &initial.metadata.name;
    assert_eq!(
        client.get_config_map("analytics", name)?.as_ref(),
        Some(&current)
    );
    client.delete_config_map("analytics", name)?;
    let recreated = client.create_config_map(initial)?;
    assert_ne!(recreated.metadata.uid, current.metadata.uid);
    assert_ne!(
        recreated.metadata.resource_version,
        current.metadata.resource_version
    );
    assert_eq!(
        client.update_config_map(current).unwrap_err().code,
        ErrorCode::Fencing
    );
    Ok(())
}

#[test]
fn only_one_writer_can_commit_the_same_version() -> Result<()> {
    let client = InMemoryKubernetesClient::new();
    let map = client.create_config_map(build_jobmanager_manifest(&options(), None)?.config_map)?;
    let results = std::thread::scope(|scope| {
        let update = || client.update_config_map(map.clone());
        let a = scope.spawn(update);
        let b = scope.spawn(update);
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let error = results.into_iter().find_map(Result::err).unwrap();
    assert_eq!(error.code, ErrorCode::Fencing);
    Ok(())
}

#[test]
fn pod_selectors_namespaces_and_events_are_isolated() -> Result<()> {
    let client = InMemoryKubernetesClient::new();
    let opts = options();
    let jm = client.create_deployment(build_jobmanager_manifest(&opts, None)?.deployment)?;
    let pod = build_taskmanager_pod(&opts, &jm, 1, 1, WorkerSpec::from(&opts))?;
    let mut other = pod.clone();
    other.metadata.namespace = "elsewhere".into();
    let added = client.create_pod(pod.clone())?;
    assert!(client.create_pod(pod).is_err());
    let other = client.create_pod(other)?;
    let name = &added.metadata.name;
    let mut labels = Labels::from([
        ("team".into(), "data".into()),
        ("app".into(), "stream-42".into()),
    ]);
    assert_eq!(client.list_pods("analytics", &labels)?, vec![added.clone()]);
    labels.insert("component".into(), "jobmanager".into());
    assert!(client.list_pods("analytics", &labels)?.is_empty());
    client.simulate_pod_failure("analytics", name)?;
    let failed = client.get_pod("analytics", name)?.unwrap();
    assert!(failed.is_terminated());
    assert_ne!(
        added.metadata.resource_version,
        failed.metadata.resource_version
    );
    client.delete_pod("analytics", name)?;
    client.delete_pod("analytics", name)?;
    assert!(client.simulate_pod_failure("analytics", name).is_err());
    assert_eq!(client.get_pod("elsewhere", name)?, Some(other.clone()));
    assert_eq!(
        client.drain_pod_events()?,
        vec![
            PodEvent::Added(added),
            PodEvent::Added(other),
            PodEvent::Modified(failed.clone()),
            PodEvent::Deleted(failed),
        ]
    );
    assert!(client.drain_pod_events()?.is_empty());
    Ok(())
}
