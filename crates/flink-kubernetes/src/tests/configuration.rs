use super::*;
use crate::KubernetesConfigOptions as Options;
use rh_common_config::Configuration;

#[test]
fn configuration_defaults_and_generated_cluster_id() -> Result<()> {
    let defaults = Options::from_configuration(&Configuration::new())?;
    assert!(defaults.cluster_id.starts_with("flink-"));
    assert_eq!(defaults.namespace, "default");
    assert_eq!(defaults.container_image, "flink:2.0.0");
    assert_eq!(
        defaults.container_image_pull_policy,
        ImagePullPolicy::IfNotPresent
    );
    assert_eq!(
        defaults.rest_service_exposed_type,
        ServiceExposedType::ClusterIP
    );
    assert_eq!(defaults.service_account, "default");
    assert_eq!(defaults.jobmanager_replicas, 1);
    assert_eq!(defaults.taskmanager_slots, 1);
    assert_eq!(defaults.taskmanager_cpu, 1.0);
    assert!(!defaults.high_availability_enabled);
    assert_eq!(
        (
            defaults.lease_duration_ms,
            defaults.renew_deadline_ms,
            defaults.retry_period_ms
        ),
        (15_000, 15_000, 5000)
    );
    Ok(())
}

#[test]
fn configuration_and_map_apply_the_same_overrides() -> Result<()> {
    let mut config = Configuration::new();
    let mut map = BTreeMap::new();
    for (key, value) in [
        ("kubernetes.cluster-id", "test-1"),
        ("kubernetes.namespace", "my-ns"),
        ("kubernetes.container.image.ref", "repo/flink:2"),
        ("kubernetes.container.image.pull-policy", "Always"),
        ("kubernetes.rest-service.exposed.type", "LoadBalancer"),
        ("kubernetes.jobmanager.cpu.amount", "0.75"),
        ("jobmanager.memory.process.size", "2g"),
        ("kubernetes.jobmanager.replicas", "3"),
        ("kubernetes.taskmanager.cpu.amount", "1.5"),
        ("taskmanager.memory.process.size", "4096 MiB"),
        ("taskmanager.numberOfTaskSlots", "6"),
        ("kubernetes.service-account", "flink.svc"),
        (Options::LABELS, "env:prod,zone=eu"),
        (Options::ANNOTATIONS, "example.com/url:https://example.com"),
        (Options::HIGH_AVAILABILITY_ENABLED, "true"),
        (Options::HA_CONFIGMAP_PREFIX, "ha-test"),
        (Options::LEASE_DURATION_MS, "1 min"),
        (Options::RENEW_DEADLINE_MS, "40s"),
        (Options::RETRY_PERIOD_MS, "2000"),
    ] {
        config.set(key, value);
        map.insert(key.into(), value.into());
    }
    let parsed = Options::from_configuration(&config)?;
    assert_eq!(parsed, Options::from_map(&map)?);
    assert_eq!(parsed.cluster_id, "test-1");
    assert_eq!(parsed.namespace, "my-ns");
    assert_eq!(parsed.container_image, "repo/flink:2");
    assert_eq!(parsed.container_image_pull_policy, ImagePullPolicy::Always);
    assert_eq!(
        parsed.rest_service_exposed_type,
        ServiceExposedType::LoadBalancer
    );
    assert_eq!(parsed.jobmanager_cpu, 0.75);
    assert_eq!(parsed.jobmanager_memory_mb, 2048);
    assert_eq!(parsed.jobmanager_replicas, 3);
    assert_eq!(parsed.taskmanager_cpu, 1.5);
    assert_eq!(parsed.taskmanager_memory_mb, 4096);
    assert_eq!(parsed.taskmanager_slots, 6);
    assert_eq!(parsed.service_account, "flink.svc");
    assert_eq!(parsed.labels["env"], "prod");
    assert_eq!(parsed.labels["zone"], "eu");
    assert_eq!(parsed.annotations["example.com/url"], "https://example.com");
    assert!(parsed.high_availability_enabled);
    assert_eq!(parsed.ha_configmap_prefix, "ha-test");
    assert_eq!(
        (
            parsed.lease_duration_ms,
            parsed.renew_deadline_ms,
            parsed.retry_period_ms
        ),
        (60_000, 40_000, 2000)
    );
    Ok(())
}

#[test]
fn flink_toml_and_default_cpu_per_slot() -> Result<()> {
    let config = Configuration::from_toml(
        r#"
        [kubernetes]
        cluster-id = "job"
        container.image = "custom:2"
        jobmanager.replicas = 2
        [taskmanager]
        numberOfTaskSlots = 4
        [high-availability]
        type = "kubernetes"
    "#,
    )?;
    let parsed = Options::from_configuration(&config)?;
    assert_eq!(parsed.cluster_id, "job");
    assert_eq!(parsed.container_image, "custom:2");
    assert_eq!(parsed.taskmanager_cpu, 4.0);
    assert!(parsed.high_availability_enabled);
    Ok(())
}

#[test]
fn dns_boundaries_for_clusters_and_namespaces() -> Result<()> {
    for id in ["a", "a-b-3", &"x".repeat(45)] {
        Options::new(id).validate()?;
    }
    for id in [
        "",
        "Upper",
        "9jobs",
        "-abc",
        "abc-",
        "bad_id",
        "a.b",
        "æ",
        &"x".repeat(46),
    ] {
        let raw = BTreeMap::from([(Options::CLUSTER_ID.to_owned(), id.to_owned())]);
        assert_eq!(
            Options::from_map(&raw).unwrap_err().code,
            ErrorCode::Config,
            "{id}"
        );
    }
    let mut opts = options();
    opts.namespace = "a".repeat(63);
    opts.validate()?;
    for ns in ["", "A", "bad ns", "a.b", "-job", "job-", &"x".repeat(64)] {
        opts.namespace = ns.into();
        assert_eq!(opts.validate().unwrap_err().code, ErrorCode::Config);
    }
    Ok(())
}

#[test]
fn invalid_overrides_are_not_silently_defaulted() {
    for (key, value) in [
        (Options::CONTAINER_IMAGE, "bad name"),
        (Options::CONTAINER_IMAGE_PULL_POLICY, "Sometimes"),
        (Options::REST_SERVICE_EXPOSED_TYPE, "ExternalName"),
        (Options::JOBMANAGER_CPU, "NaN"),
        (Options::JOBMANAGER_CPU, "-2"),
        (Options::JOBMANAGER_MEMORY_MB, "0"),
        (Options::JOBMANAGER_REPLICAS, "0"),
        (Options::JOBMANAGER_REPLICAS, "2"),
        (Options::TASKMANAGER_CPU, "inf"),
        (Options::TASKMANAGER_CPU, "0"),
        (Options::TASKMANAGER_MEMORY_MB, "5tb"),
        (Options::TASKMANAGER_MEMORY_MB, "4294967296"),
        (Options::TASKMANAGER_SLOTS, "-1"),
        (Options::TASKMANAGER_SLOTS, "0"),
        (Options::LABELS, "bad"),
        (Options::LABELS, "abc:bad/value"),
        (Options::ANNOTATIONS, "Bad Domain/key:x"),
        (Options::SERVICE_ACCOUNT, "bad/name"),
        (Options::HIGH_AVAILABILITY_ENABLED, "maybe"),
        (Options::HA_CONFIGMAP_PREFIX, "-"),
        (Options::LEASE_DURATION_MS, "1s"),
        (Options::RENEW_DEADLINE_MS, "0"),
        (Options::RETRY_PERIOD_MS, "15s"),
        (Options::RETRY_PERIOD_MS, "0"),
        (Options::LEASE_DURATION_MS, "18446744073709551615s"),
    ] {
        let mut config = Configuration::new();
        config.set(Options::CLUSTER_ID, "valid");
        config.set(key, value);
        assert_eq!(
            Options::from_configuration(&config).unwrap_err().code,
            ErrorCode::Config,
            "{key}={value}"
        );
    }
}
