use super::*;
use crate::KubernetesHaConfigMapLeaderElection as Election;

#[test]
fn one_leader_renews_and_releases_for_immediate_handoff() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut a = Election::new(&opts, client.clone(), "jm-a")?;
    let mut b = Election::new(&opts, client.clone(), "jm-b")?;
    let mut duplicate = Election::new(&opts, client.clone(), "jm-a")?;
    assert_eq!(a.config_map_name(), "my-ha-stream-42-leader");
    assert!(a.try_acquire(10)?);
    assert!(a.has_leadership(11)?);
    assert!(!duplicate.try_acquire(12)?);
    assert!(!b.try_acquire(13)?);
    assert!(!b.renew(14)?);
    assert!(!b.release()?);
    let initial = client
        .get_config_map("analytics", a.config_map_name())?
        .unwrap();
    assert_eq!(initial.metadata.annotations[LEADER_ANNOTATION], "jm-a");
    assert_eq!(initial.spec.data[LEASE_EXPIRY_KEY], "110");
    assert!(a.renew(80)?);
    let renewed = client
        .get_config_map("analytics", a.config_map_name())?
        .unwrap();
    assert_ne!(
        initial.metadata.resource_version,
        renewed.metadata.resource_version
    );
    assert_eq!(renewed.spec.data[LEASE_EXPIRY_KEY], "180");
    assert!(!b.try_acquire(110)?);
    assert!(a.release()?);
    assert!(!a.release()?);
    let released = client
        .get_config_map("analytics", a.config_map_name())?
        .unwrap();
    assert!(!released
        .metadata
        .annotations
        .contains_key(LEADER_ANNOTATION));
    assert!(!released.spec.data.contains_key(LEASE_EXPIRY_KEY));
    assert_eq!(released.metadata.annotations["example.org/owner"], "ops");
    assert!(b.try_acquire(111)?);
    assert!(!a.has_leadership(111)?);
    assert!(b.has_leadership(111)?);
    Ok(())
}

#[test]
fn missed_renewal_revokes_locally_before_lease_becomes_available() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut a = Election::new(&opts, client.clone(), "a")?;
    let mut b = Election::new(&opts, client, "b")?;
    assert!(a.try_acquire(1000)?);
    assert!(a.has_leadership(1079)?);
    assert!(!a.has_leadership(1080)?);
    assert!(!a.renew(1081)?);
    assert!(!b.try_acquire(1099)?);
    assert!(b.try_acquire(1100)?);
    assert!(!a.try_acquire(1100)?);
    assert!(b.has_leadership(1100)?);
    Ok(())
}

#[test]
fn stale_release_cannot_clear_a_successors_lease() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut a = Election::new(&opts, client.clone(), "a")?;
    let mut b = Election::new(&opts, client, "b")?;
    assert!(a.try_acquire(0)?);
    assert!(b.try_acquire(100)?);
    assert_eq!(a.release().unwrap_err().code, ErrorCode::Fencing);
    assert!(b.has_leadership(101)?);
    Ok(())
}

#[test]
fn changed_version_fences_renewal_and_is_detected_on_read() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut leader = Election::new(&ha_options(), client.clone(), "a")?;
    assert!(leader.try_acquire(0)?);
    let mut map = client
        .get_config_map("analytics", leader.config_map_name())?
        .unwrap();
    map.spec.data.insert("other".into(), "writer".into());
    client.update_config_map(map)?;
    assert_eq!(leader.renew(1).unwrap_err().code, ErrorCode::Fencing);
    assert!(!leader.has_leadership(2)?);
    assert!(!leader.release()?);
    assert!(leader.try_acquire(100)?);
    let mut map = client
        .get_config_map("analytics", leader.config_map_name())?
        .unwrap();
    assert_eq!(map.spec.data["other"], "writer");
    map.metadata
        .annotations
        .insert(LEADER_ANNOTATION.into(), "b".into());
    client.update_config_map(map)?;
    assert!(!leader.has_leadership(101)?);
    assert!(!leader.renew(102)?);
    Ok(())
}

#[test]
fn malformed_leases_and_overflow_fail_closed() -> Result<()> {
    let client = Arc::new(InMemoryKubernetesClient::new());
    let opts = ha_options();
    assert!(Election::new(&opts, client.clone(), " ").is_err());
    let mut leader = Election::new(&opts, client.clone(), "a")?;
    assert!(leader.try_acquire(u64::MAX).is_err());
    assert!(leader.try_acquire(100)?);
    let mut map = client
        .get_config_map("analytics", leader.config_map_name())?
        .unwrap();
    map.spec.data.insert(LEASE_EXPIRY_KEY.into(), "bad".into());
    let bad = client.update_config_map(map)?;
    assert!(leader.try_acquire(150).is_err());
    assert_eq!(
        client.get_config_map("analytics", leader.config_map_name())?,
        Some(bad)
    );
    Ok(())
}

#[test]
fn metadata_crud_is_persistent_and_keyed_by_job_and_checkpoint() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut store = KubernetesHaMetadataStore::new(&opts, client.clone())?;
    let a = JobID::from_parts(0, 1);
    let b = JobID::from_parts(0, 2);
    assert_eq!(store.config_map_name(), "my-ha-stream-42-metadata");
    assert_eq!(store.get_job_graph(a), None);
    store.put_job_graph(a, "graph-v1")?;
    store.put_job_graph(b, "other")?;
    store.put_job_graph(a, "graph-v2")?;
    store.put_completed_checkpoint(a, 7, "s3://bucket/7")?;
    store.put_completed_checkpoint(a, 8, "s3://bucket/8")?;
    store.put_completed_checkpoint(b, 7, "file:///other/7")?;
    let mut recovered = KubernetesHaMetadataStore::new(&opts, client.clone())?;
    assert_eq!(recovered.get_job_graph(a), Some("graph-v2"));
    assert_eq!(
        recovered.get_completed_checkpoint(a, 7),
        Some("s3://bucket/7")
    );
    recovered.delete_job_graph(a)?;
    recovered.delete_completed_checkpoint(a, 7)?;
    store.refresh()?;
    assert_eq!(store.get_job_graph(a), None);
    assert_eq!(store.get_completed_checkpoint(a, 7), None);
    assert_eq!(store.get_completed_checkpoint(a, 8), Some("s3://bucket/8"));
    assert_eq!(store.get_job_graph(b), Some("other"));
    assert_eq!(
        store.get_completed_checkpoint(b, 7),
        Some("file:///other/7")
    );
    assert!(store.put_completed_checkpoint(a, 9, "").is_err());
    Ok(())
}

#[test]
fn stale_metadata_mutations_require_refresh_before_retry() -> Result<()> {
    let opts = ha_options();
    let client = Arc::new(InMemoryKubernetesClient::new());
    let mut first = KubernetesHaMetadataStore::new(&opts, client.clone())?;
    let mut stale = KubernetesHaMetadataStore::new(&opts, client.clone())?;
    let job = JobID::from_parts(1, 2);
    assert_eq!(first.resource_version(), stale.resource_version());
    first.put_job_graph(job, "committed")?;
    assert_ne!(first.resource_version(), stale.resource_version());
    assert_eq!(
        stale
            .put_completed_checkpoint(job, 42, "lost")
            .unwrap_err()
            .code,
        ErrorCode::Fencing
    );
    assert_eq!(stale.get_completed_checkpoint(job, 42), None);
    assert_eq!(
        stale.delete_job_graph(job).unwrap_err().code,
        ErrorCode::Fencing
    );
    stale.refresh()?;
    assert_eq!(stale.get_job_graph(job), Some("committed"));
    stale.put_completed_checkpoint(job, 42, "saved")?;
    first.refresh()?;
    assert_eq!(first.get_completed_checkpoint(job, 42), Some("saved"));
    client.delete_config_map("analytics", stale.config_map_name())?;
    assert_eq!(first.refresh().unwrap_err().code, ErrorCode::Fencing);
    assert_eq!(
        stale.delete_completed_checkpoint(job, 42).unwrap_err().code,
        ErrorCode::Fencing
    );
    Ok(())
}
