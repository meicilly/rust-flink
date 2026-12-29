use super::*;

#[test]
fn lifecycle_allocation_and_release() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut driver = KubernetesResourceManagerDriver::new(opts.clone(), client.clone());
    let worker = WorkerSpec::from(&opts);
    assert!(driver.request_resource(worker).is_err());
    assert!(driver.initialize(false).is_err());
    deploy(&opts, &client)?;
    assert!(driver.initialize(false)?.is_empty());
    assert!(driver.initialize(true).is_err());
    assert!(driver
        .request_resource(WorkerSpec {
            cpu: f64::NAN,
            ..worker
        })
        .is_err());
    let first = driver.request_resource(worker)?;
    let second = driver.request_resource(worker)?;
    assert_eq!(first.metadata.name, "stream-42-taskmanager-1-1");
    assert_eq!(second.metadata.name, "stream-42-taskmanager-1-2");
    driver.release_resource(&first.metadata.name)?;
    driver.release_resource(&first.metadata.name)?;
    assert!(client.get_pod("analytics", &first.metadata.name)?.is_none());
    assert!(driver.reconcile_pods()?.is_empty());
    driver.terminate()?;
    assert!(driver.request_resource(worker).is_err());
    assert!(driver.reconcile_pods().is_err());
    assert_eq!(client.list_pods("analytics", &Labels::new())?, vec![second]);
    Ok(())
}

#[test]
fn recovery_skips_failed_and_unrelated_pods_and_advances_attempt() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let jm = deploy(&opts, &client)?.jm_deployment;
    let worker = WorkerSpec::from(&opts);
    let live = client.create_pod(build_taskmanager_pod(&opts, &jm, 2, 3, worker)?)?;
    let failed = client.create_pod(build_taskmanager_pod(&opts, &jm, 5, 1, worker)?)?;
    client.simulate_pod_failure(&opts.namespace, &failed.metadata.name)?;
    let mut foreign = build_taskmanager_pod(&opts, &jm, 100, 1, worker)?;
    foreign.metadata.owner_references[0].uid = "old-uid".into();
    let foreign = client.create_pod(foreign)?;
    let mut driver = KubernetesResourceManagerDriver::new(opts.clone(), client.clone());
    assert_eq!(driver.initialize(true)?, vec![live.metadata.name.clone()]);
    assert!(client
        .get_pod("analytics", &failed.metadata.name)?
        .is_none());
    assert_eq!(
        driver.request_resource(worker)?.metadata.name,
        "stream-42-taskmanager-6-1"
    );
    driver.terminate()?;
    assert!(driver.initialize(false)?.is_empty());
    assert_eq!(
        client.list_pods("analytics", &Labels::new())?,
        vec![foreign]
    );
    assert_eq!(
        driver.request_resource(worker)?.metadata.name,
        "stream-42-taskmanager-7-1"
    );
    Ok(())
}

#[test]
fn reconciliation_reports_failure_and_disappearance_exactly_once() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    deploy(&opts, &client)?;
    let worker = WorkerSpec::from(&opts);
    let mut driver = KubernetesResourceManagerDriver::new(opts, client.clone());
    driver.initialize(true)?;
    let failed = driver.request_resource(worker)?.metadata.name;
    let missing = driver.request_resource(worker)?.metadata.name;
    let live = driver.request_resource(worker)?.metadata.name;
    client.simulate_pod_failure("analytics", &failed)?;
    client.delete_pod("analytics", &missing)?;
    assert_eq!(driver.reconcile_pods()?, vec![failed.clone(), missing]);
    assert!(driver.reconcile_pods()?.is_empty());
    assert!(driver.on_pod_terminated(&failed)?.is_none());
    assert!(client.get_pod("analytics", &failed)?.is_none());
    assert!(client.get_pod("analytics", &live)?.is_some());
    assert_eq!(
        driver.request_resource(worker)?.metadata.name,
        "stream-42-taskmanager-1-4"
    );
    client.simulate_pod_failure("analytics", &live)?;
    assert_eq!(driver.on_pod_terminated(&live)?, Some(live.clone()));
    assert!(client.get_pod("analytics", &live)?.is_none());
    assert!(driver.reconcile_pods()?.is_empty());
    Ok(())
}

#[test]
fn replaced_pod_is_reported_but_never_deleted_as_the_old_worker() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    deploy(&opts, &client)?;
    let worker = WorkerSpec::from(&opts);
    let mut driver = KubernetesResourceManagerDriver::new(opts, client.clone());
    driver.initialize(true)?;
    let pod = driver.request_resource(worker)?;
    let name = pod.metadata.name.clone();
    client.delete_pod("analytics", &name)?;
    let replacement = client.create_pod(pod)?;
    assert_eq!(driver.reconcile_pods()?, vec![name.clone()]);
    driver.release_resource(&name)?;
    assert_eq!(client.get_pod("analytics", &name)?, Some(replacement));
    Ok(())
}

#[test]
fn a_name_collision_does_not_block_subsequent_allocations() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let jm = deploy(&opts, &client)?.jm_deployment;
    let worker = WorkerSpec::from(&opts);
    let mut driver = KubernetesResourceManagerDriver::new(opts.clone(), client.clone());
    driver.initialize(true)?;
    let mut conflict = build_taskmanager_pod(&opts, &jm, 1, 1, worker)?;
    conflict.metadata.owner_references.clear();
    let conflict = client.create_pod(conflict)?;
    assert!(driver.request_resource(worker).is_err());
    let created = driver.request_resource(worker)?;
    assert_eq!(created.metadata.name, "stream-42-taskmanager-1-2");
    driver.release_resource(&conflict.metadata.name)?;
    assert_eq!(
        client.get_pod(&opts.namespace, &conflict.metadata.name)?,
        Some(conflict)
    );
    Ok(())
}

#[test]
fn a_previous_driver_cannot_create_workers_after_redeployment() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    deploy(&opts, &client)?;
    let mut driver = KubernetesResourceManagerDriver::new(opts.clone(), client.clone());
    driver.initialize(true)?;
    KubernetesClusterDescriptor::new(opts.clone(), client.clone())
        .kill_cluster(&opts.cluster_id)?;
    deploy(&opts, &client)?;
    assert_eq!(
        driver
            .request_resource(WorkerSpec::from(&opts))
            .unwrap_err()
            .code,
        ErrorCode::Fencing
    );
    assert!(client.list_pods("analytics", &Labels::new())?.is_empty());
    Ok(())
}
