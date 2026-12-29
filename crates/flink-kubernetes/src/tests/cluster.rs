use super::*;

#[test]
fn session_deploy_and_retrieve_use_persisted_objects() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let descriptor = KubernetesClusterDescriptor::new(opts.clone(), client.clone());
    assert!(descriptor.retrieve(&opts.cluster_id).is_err());
    let info = descriptor.deploy_session_cluster(ClusterSpecification {
        jobmanager_memory_mb: Some(3072),
        taskmanager_memory_mb: Some(4096),
        taskmanager_slots: Some(4),
    })?;
    assert_eq!(info.cluster_id, "stream-42");
    assert_eq!(
        info.web_interface_url,
        "http://stream-42-rest.analytics:8081"
    );
    assert_eq!(info.rest_port, 8081);
    assert_eq!(info.services.len(), 2);
    let jm = &info.jm_deployment;
    assert_eq!(
        jm.spec.template.spec.containers[0].resources.requests["memory"],
        "3072Mi"
    );
    let owner = jm.owner_reference()?;
    for meta in [
        &info.services[0].metadata,
        &info.services[1].metadata,
        &info.configmap.metadata,
    ] {
        assert_eq!(meta.owner_references, [owner.clone()]);
        assert!(meta.resource_version.is_some());
    }
    let config = &info.configmap.spec.data[FLINK_CONFIG_FILE];
    assert!(config.contains("execution.target: kubernetes-session"));
    assert!(config.contains("taskmanager.memory.process.size: 4096m"));
    assert!(config.contains("taskmanager.numberOfTaskSlots: 4"));
    assert!(descriptor
        .deploy_session_cluster(ClusterSpecification::default())
        .is_err());
    let other = KubernetesClusterDescriptor::new(
        KubernetesConfigOptions {
            cluster_id: "other".into(),
            ..opts
        },
        client.clone(),
    );
    assert_eq!(other.retrieve(&info.cluster_id)?, info);
    client.delete_service("analytics", "stream-42-rest")?;
    assert!(descriptor.retrieve(&info.cluster_id).is_err());
    Ok(())
}

#[test]
fn application_config_preserves_argument_boundaries() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let descriptor = KubernetesClusterDescriptor::new(opts, client.clone());
    let app = ApplicationConfiguration {
        main_class: "com.example.WordCount".into(),
        args: vec![
            "--input".into(),
            "a b".into(),
            "foo\nrest.port: 1234".into(),
            "\"".into(),
        ],
    };
    let info =
        descriptor.deploy_application_cluster(ClusterSpecification::default(), app.clone())?;
    assert_eq!(
        info.jm_deployment.spec.template.spec.containers[0].args[1],
        "kubernetes-application"
    );
    let yaml = &info.configmap.spec.data[FLINK_CONFIG_FILE];
    assert!(yaml.contains("execution.target: kubernetes-application"));
    assert!(yaml.contains("$internal.application.main: \"com.example.WordCount\""));
    let args = yaml
        .lines()
        .find_map(|line| line.strip_prefix("$internal.application.program-args: "))
        .unwrap();
    assert_eq!(serde_json::from_str::<Vec<String>>(args).unwrap(), app.args);
    assert_eq!(descriptor.retrieve("stream-42")?, info);
    descriptor.kill_cluster("stream-42")?;
    assert!(client.list_services("analytics")?.is_empty());
    Ok(())
}

#[test]
fn invalid_spec_or_application_creates_nothing() {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let descriptor = KubernetesClusterDescriptor::new(options(), client.clone());
    let invalid = ClusterSpecification {
        taskmanager_slots: Some(0),
        ..Default::default()
    };
    assert_eq!(
        descriptor.deploy_session_cluster(invalid).unwrap_err().code,
        ErrorCode::Config
    );
    let app = ApplicationConfiguration {
        main_class: " ".into(),
        args: vec![],
    };
    assert_eq!(
        descriptor
            .deploy_application_cluster(Default::default(), app)
            .unwrap_err()
            .code,
        ErrorCode::Config
    );
    assert!(client
        .get_deployment("analytics", "stream-42")
        .unwrap()
        .is_none());
}

#[test]
fn partial_deployment_rolls_back_only_its_own_resources() -> Result<()> {
    let opts = options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut conflict = build_jobmanager_manifest(&opts, None)?.config_map;
    conflict.metadata.labels.clear();
    let existing = client.create_config_map(conflict)?;
    assert!(deploy(&opts, &client).is_err());
    assert!(client.get_deployment("analytics", "stream-42")?.is_none());
    assert!(client.list_services("analytics")?.is_empty());
    assert_eq!(
        client.list_config_maps("analytics", &Labels::new())?,
        vec![existing]
    );
    Ok(())
}

#[test]
fn cluster_teardown_cleans_workers_and_ha_without_crossing_cluster_or_namespace() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let info = deploy(&opts, &client)?;
    let pod = build_taskmanager_pod(&opts, &info.jm_deployment, 1, 1, WorkerSpec::from(&opts))?;
    client.create_pod(pod)?;
    let mut election = KubernetesHaConfigMapLeaderElection::new(&opts, client.clone(), "jm")?;
    assert!(election.try_acquire(0)?);
    let mut store = KubernetesHaMetadataStore::new(&opts, client.clone())?;
    store.put_job_graph(JobID::from_parts(1, 0), "plan")?;
    assert_eq!(
        client.list_config_maps("analytics", &Labels::new())?.len(),
        3
    );
    let neighbor = deploy(
        &KubernetesConfigOptions {
            cluster_id: "stream-420".into(),
            ..opts.clone()
        },
        &client,
    )?;
    let other = KubernetesConfigOptions {
        namespace: "elsewhere".into(),
        ..opts.clone()
    };
    let elsewhere = deploy(&other, &client)?;
    let descriptor = KubernetesClusterDescriptor::new(opts, client.clone());
    descriptor.kill_cluster("stream-42")?;
    descriptor.kill_cluster("stream-42")?;
    assert!(descriptor.retrieve("stream-42").is_err());
    assert!(client.get_deployment("analytics", "stream-42")?.is_none());
    assert_eq!(client.list_services("analytics")?.len(), 2);
    assert!(client.list_pods("analytics", &Labels::new())?.is_empty());
    assert_eq!(
        client.list_config_maps("analytics", &Labels::new())?.len(),
        1
    );
    assert!(!election.has_leadership(1)?);
    assert_eq!(descriptor.retrieve("stream-420")?, neighbor);
    assert_eq!(
        KubernetesClusterDescriptor::new(other, client).retrieve("stream-42")?,
        elsewhere
    );
    Ok(())
}

#[test]
fn teardown_refuses_a_foreign_deployment() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut jm = build_jobmanager_manifest(&options(), None)?.deployment;
    jm.metadata.labels.clear();
    let existing = client.create_deployment(jm)?;
    let descriptor = KubernetesClusterDescriptor::new(options(), client.clone());
    assert!(descriptor.kill_cluster("stream-42").is_err());
    assert_eq!(
        client.get_deployment("analytics", "stream-42")?,
        Some(existing)
    );
    Ok(())
}
