use super::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

fn json_roundtrip<T>(resource: &T) -> Value
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let value = serde_json::to_value(resource).unwrap();
    assert_eq!(
        &serde_json::from_value::<T>(value.clone()).unwrap(),
        resource
    );
    value
}

#[test]
fn deployment_selectors_cannot_be_overridden_by_user_labels() -> Result<()> {
    let mut opts = ha_options();
    opts.jobmanager_replicas = 3;
    opts.jobmanager_cpu = 0.5;
    opts.jobmanager_memory_mb = 2048;
    opts.labels.insert("app".into(), "wrong".into());
    opts.labels.insert("component".into(), "wrong".into());
    opts.labels.insert("type".into(), "wrong".into());
    let manifest = build_jobmanager_manifest(&opts, None)?;
    let deployment = json_roundtrip(&manifest.deployment);
    let selector =
        json!({"app":"stream-42", "type":"flink-native-kubernetes", "component":"jobmanager"});
    assert_eq!(deployment["apiVersion"], "apps/v1");
    assert_eq!(deployment["kind"], "Deployment");
    assert_eq!(deployment["metadata"]["namespace"], "analytics");
    assert_eq!(deployment["metadata"]["name"], "stream-42");
    assert!(deployment["metadata"].get("resourceVersion").is_none());
    assert_eq!(deployment["spec"]["replicas"], 3);
    assert_eq!(deployment["spec"]["selector"]["matchLabels"], selector);
    let template = &deployment["spec"]["template"];
    assert_eq!(
        template["metadata"]["labels"],
        deployment["metadata"]["labels"]
    );
    assert_eq!(template["metadata"]["labels"]["team"], "data");
    assert_eq!(
        template["metadata"]["annotations"]["example.org/owner"],
        "ops"
    );
    assert!(manifest
        .deployment
        .spec
        .template
        .metadata
        .matches(&manifest.deployment.spec.selector.match_labels));
    assert_eq!(template["spec"]["serviceAccountName"], "flink-runner");
    let jm = &template["spec"]["containers"][0];
    assert_eq!(jm["image"], "flink:2.0.0");
    assert_eq!(jm["imagePullPolicy"], "IfNotPresent");
    assert_eq!(
        jm["resources"]["requests"],
        json!({"cpu":"0.5", "memory":"2048Mi"})
    );
    assert_eq!(jm["resources"]["requests"], jm["resources"]["limits"]);
    assert_eq!(
        jm["ports"],
        json!([
            {"name":"jobmanager-rpc", "containerPort":6123},
            {"name":"blobserver", "containerPort":6124},
            {"name":"rest", "containerPort":8081}
        ])
    );
    for probe in ["livenessProbe", "readinessProbe"] {
        assert_eq!(
            jm[probe]["httpGet"],
            json!({"path":"/overview", "port":8081})
        );
    }
    assert!(jm["env"]
        .as_array()
        .unwrap()
        .contains(&json!({"name":"FLINK_CLUSTER_ID","value":"stream-42"})));
    assert_eq!(jm["args"][1], "kubernetes-session");
    assert_eq!(manifest, build_jobmanager_manifest(&opts, None)?);
    Ok(())
}

#[test]
fn services_expose_the_right_ports_and_kubernetes_types() -> Result<()> {
    for (mode, expected_type, headless) in [
        (ServiceExposedType::ClusterIP, "ClusterIP", false),
        (ServiceExposedType::NodePort, "NodePort", false),
        (ServiceExposedType::LoadBalancer, "LoadBalancer", false),
        (ServiceExposedType::HeadlessClusterIP, "ClusterIP", true),
    ] {
        let mut opts = options();
        opts.rest_service_exposed_type = mode;
        let manifest = build_jobmanager_manifest(&opts, None)?;
        let internal = json_roundtrip(&manifest.internal_service);
        let rest = json_roundtrip(&manifest.rest_service);
        assert_eq!(internal["metadata"]["name"], "stream-42");
        assert_eq!(internal["spec"]["type"], "ClusterIP");
        assert_eq!(internal["spec"]["clusterIP"], "None");
        assert_eq!(
            internal["spec"]["ports"],
            json!([
                {"name":"jobmanager-rpc","port":6123,"targetPort":6123},
                {"name":"blobserver","port":6124,"targetPort":6124}
            ])
        );
        assert_eq!(rest["metadata"]["name"], "stream-42-rest");
        assert_eq!(rest["spec"]["type"], expected_type);
        assert_eq!(
            rest["spec"]["clusterIP"].as_str(),
            headless.then_some("None")
        );
        assert_eq!(
            rest["spec"]["ports"],
            json!([{"name":"rest","port":8081,"targetPort":8081}])
        );
        for service in [&manifest.internal_service, &manifest.rest_service] {
            assert_eq!(
                service.spec.selector,
                manifest.deployment.spec.selector.match_labels
            );
        }
    }
    Ok(())
}

#[test]
fn flink_configuration_is_top_level_data_mounted_into_the_pod() -> Result<()> {
    let manifest = build_jobmanager_manifest(&ha_options(), None)?;
    let map = json_roundtrip(&manifest.config_map);
    assert_eq!(map["kind"], "ConfigMap");
    assert!(map.get("spec").is_none());
    assert_eq!(map["metadata"]["name"], "flink-config-stream-42");
    let config = map["data"]["config.yaml"].as_str().unwrap();
    for line in [
        r#"kubernetes.container.image.ref: "flink:2.0.0""#,
        r#"kubernetes.service-account: "flink-runner""#,
        r#"kubernetes.taskmanager.labels: {"team":"data"}"#,
        r#"kubernetes.taskmanager.annotations: {"example.org/owner":"ops"}"#,
        "jobmanager.rpc.address: stream-42.analytics",
        "jobmanager.rpc.port: 6123",
        "blob.server.port: 6124",
        "rest.port: 8081",
        "taskmanager.numberOfTaskSlots: 1",
        "high-availability.type: kubernetes",
        r#"kubernetes.ha.configmap-prefix: "my-ha""#,
        "high-availability.kubernetes.leader-election.retry-period: 20 ms",
    ] {
        assert!(config.lines().any(|s| s == line), "missing {line}");
    }
    let spec = &manifest.deployment.spec.template.spec;
    let mount = &spec.containers[0].volume_mounts[0];
    assert_eq!(
        spec.volumes[0].config_map.name,
        manifest.config_map.metadata.name
    );
    assert_eq!(spec.volumes[0].name, mount.name);
    assert_eq!(mount.mount_path, "/opt/flink/conf/config.yaml");
    assert!(mount.read_only);
    Ok(())
}

#[test]
fn worker_has_persisted_owner_and_worker_specific_resources() -> Result<()> {
    let opts = options();
    let client = InMemoryKubernetesClient::new();
    let deployment = build_jobmanager_manifest(&opts, None)?.deployment;
    let worker = WorkerSpec {
        cpu: 1.5,
        memory_mb: 4096,
        slots: 3,
    };
    assert!(build_taskmanager_pod(&opts, &deployment, 2, 7, worker).is_err());
    let deployment = client.create_deployment(deployment)?;
    let pod = build_taskmanager_pod(&opts, &deployment, 2, 7, worker)?;
    let value = json_roundtrip(&pod);
    assert_eq!(value["kind"], "Pod");
    assert_eq!(value["metadata"]["name"], "stream-42-taskmanager-2-7");
    assert_eq!(
        value["metadata"]["labels"],
        json!({
            "type":"flink-native-kubernetes","app":"stream-42","component":"taskmanager","team":"data"
        })
    );
    assert_eq!(
        value["metadata"]["ownerReferences"],
        json!([{
            "apiVersion":"apps/v1","kind":"Deployment","name":"stream-42",
            "uid":deployment.metadata.uid,"controller":true
        }])
    );
    assert_eq!(value["spec"]["restartPolicy"], "Never");
    assert_eq!(value["spec"]["serviceAccountName"], "flink-runner");
    assert_eq!(
        value["spec"]["volumes"][0]["configMap"]["name"],
        "flink-config-stream-42"
    );
    let tm = &value["spec"]["containers"][0];
    assert_eq!(
        tm["resources"]["limits"],
        json!({"cpu":"1.5","memory":"4096Mi"})
    );
    assert_eq!(tm["resources"]["requests"], tm["resources"]["limits"]);
    assert_eq!(tm["ports"][0]["containerPort"], 6122);
    assert!(tm["env"]
        .as_array()
        .unwrap()
        .contains(&json!({"name":"JOB_MANAGER_RPC_ADDRESS","value":"stream-42.analytics"})));
    assert!(tm["args"]
        .as_array()
        .unwrap()
        .contains(&json!("-Dtaskmanager.numberOfTaskSlots=3")));
    assert!(
        build_taskmanager_pod(&opts, &deployment, 2, 8, WorkerSpec { slots: 0, ..worker }).is_err()
    );
    let mut foreign = opts.clone();
    foreign.namespace = "other".into();
    assert!(build_taskmanager_pod(&foreign, &deployment, 2, 8, worker).is_err());
    Ok(())
}
