//! Heartbeat-driven integration tests. All resource changes occur synchronously
//! with an awaited protocol operation, with no sleeps or timing assumptions.
use flink_filesystems::FileSystemRegistry;
use flink_yarn::*;
use rh_common_error::{ErrorCode, Result};
use std::{sync::Arc, time::Duration};

const WORKER: ResourceSpec = ResourceSpec::new(2048, 2);
const CAPACITY: ResourceSpec = ResourceSpec::new(5120, 5);

struct Fixture {
    rm: Arc<MockYarnClient>,
    am: Arc<MockAMRMClient>,
    id: ApplicationId,
    driver: YarnResourceManagerDriver,
}

impl Fixture {
    async fn create(max_failures: u32) -> Result<Self> {
        let rm = Arc::new(MockYarnClient::new());
        rm.set_queue_capacity("default", CAPACITY)?;
        let options = YarnConfigOptions {
            max_failed_containers: max_failures,
            staging_directory: Some("mem://user/home".into()),
            node_label: Some("am-label".into()),
            task_manager_node_label: Some("tm-label".into()),
            task_manager_jvm_args: vec!["-Dworker=enabled".into()],
            slots_per_task_manager: 2,
            task_manager: WORKER,
            ..Default::default()
        };
        let descriptor = YarnClusterDescriptor::new(
            options.clone(),
            rm.clone(),
            Arc::new(FileSystemRegistry::new()),
        )?
        .with_tokens(DelegationTokens(vec![10, 20]));
        let id = descriptor.deploy_session_cluster().await?.application_id;
        let am = Arc::new(rm.amrm_client());
        let driver =
            YarnResourceManagerDriver::new(am.clone(), options, &rm.submission_context(id)?)?;
        Ok(Self { rm, am, id, driver })
    }

    async fn running(max_failures: u32) -> Result<Self> {
        let mut fixture = Self::create(max_failures).await?;
        fixture.driver.initialize("http://am:8081").await?;
        Ok(fixture)
    }

    async fn allocate_worker(&mut self) -> Result<ContainerId> {
        self.driver.request_resource(WORKER).await?;
        let response = self.driver.heartbeat().await?;
        assert_eq!(response.allocated_containers.len(), 1);
        Ok(response.allocated_containers[0].id)
    }

    async fn available(&self) -> Result<ResourceSpec> {
        Ok(self.rm.get_queue_info("default").await?.available)
    }
}

#[tokio::test]
async fn driver_lifecycle_guards_and_normal_deregistration() -> Result<()> {
    let mut f = Fixture::create(2).await?;
    assert!(f.driver.request_resource(WORKER).await.is_err());
    assert!(f.driver.heartbeat().await.is_err());
    assert!(f.am.allocate(f.id).await.is_err());
    f.driver.initialize("http://am").await?;
    assert!(f.driver.initialize("http://am").await.is_err());
    assert!(f
        .driver
        .deregister_application(YarnApplicationState::Running, "")
        .await
        .is_err());
    assert!(f.driver.is_running());
    f.allocate_worker().await?;
    f.driver.request_resource(WORKER).await?;
    f.driver.terminate().await?;
    assert_eq!(
        f.rm.get_application_report(f.id).await?.state,
        YarnApplicationState::Finished
    );
    assert!(f.driver.active_containers().is_empty() && f.driver.pending_requests().is_empty());
    assert!(!f.driver.is_running());
    assert_eq!(f.available().await?, CAPACITY);
    assert!(f.driver.request_resource(WORKER).await.is_err());
    assert!(f.am.allocate(f.id).await.is_err());
    Ok(())
}

#[tokio::test]
async fn heartbeat_starts_matching_workers_and_releases_once() -> Result<()> {
    let mut f = Fixture::running(3).await?;
    assert_eq!(f.driver.heartbeat_interval(), Duration::from_secs(5));
    let req = f.driver.request_resource(WORKER).await?;
    assert_eq!(f.driver.heartbeat_interval(), Duration::from_millis(500));
    assert_eq!(f.am.pending_requests(f.id)?[0].request_id, req);
    assert!(f.driver.active_containers().is_empty());
    let delta = f.driver.heartbeat().await?;
    assert_eq!(delta.allocated_containers.len(), 1);
    let container = &delta.allocated_containers[0];
    assert_eq!(container.node_label.as_deref(), Some("tm-label"));
    assert_eq!(container.request_id, req);
    assert_eq!(f.am.heartbeat_count(f.id)?, 1);
    assert_eq!(f.driver.heartbeat_interval(), Duration::from_secs(5));
    let worker = &f.driver.active_containers()[&container.id];
    assert_eq!(worker.resource_id.resource_id, container.id.to_string());
    assert_eq!(worker.resource_id.metadata, container.node_id);
    let launch = f.am.launch_context(container.id)?;
    assert_eq!(launch, worker.launch_context);
    assert_eq!(launch.tokens.0, [10, 20]);
    assert_eq!(launch.environment["_FLINK_NODE_ID"], "node-1");
    assert_eq!(launch.environment["CONTAINER_ID"], container.id.to_string());
    assert_eq!(launch.environment["_APP_ID"], f.id.to_string());
    assert_eq!(
        launch.local_resources,
        f.rm.submission_context(f.id)?.am_container.local_resources
    );
    assert!(launch.commands[0].contains("org.apache.flink.yarn.YarnTaskExecutorRunner"));
    assert!(launch.commands[0].contains("-Dworker=enabled"));
    assert!(launch.commands[0].contains("-Dtaskmanager.memory.process.size=2048m"));
    assert!(launch.commands[0].contains("-Dtaskmanager.numberOfTaskSlots=2"));
    assert_eq!(f.available().await?, WORKER);
    f.driver.release_resource(container.id).await?;
    assert!(f.driver.release_resource(container.id).await.is_err());
    assert!(f.am.launch_context(container.id).is_err());
    assert_eq!(f.available().await?, ResourceSpec::new(4096, 4));
    let completed = f.driver.heartbeat().await?.completed_containers;
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].exit_status, ContainerExitStatus::Released);
    assert_eq!(f.driver.heartbeat().await?, AllocateResponse::default());
    assert_eq!(f.driver.failed_containers(), 0);
    assert!(f.driver.active_containers().is_empty() && f.driver.pending_requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn capacity_backpressure_pending_cancellation_and_reallocation() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    for spec in [
        ResourceSpec::new(0, 1),
        ResourceSpec::new(4097, 1),
        ResourceSpec::new(1024, 5),
    ] {
        assert!(f.driver.request_resource(spec).await.is_err());
    }
    assert!(f.am.pending_requests(f.id)?.is_empty());
    let mut requests = Vec::new();
    for _ in 0..4 {
        requests.push(f.driver.request_resource(WORKER).await?);
    }
    let delta = f.driver.heartbeat().await?;
    assert_eq!(delta.allocated_containers.len(), 2);
    assert_eq!(f.available().await?, ResourceSpec::default());
    assert_eq!(f.driver.pending_requests().len(), 2);
    assert_eq!(f.am.pending_requests(f.id)?.len(), 2);
    assert_eq!(f.driver.heartbeat().await?, AllocateResponse::default());
    f.driver.cancel_request(requests[2]).await?;
    assert!(f.driver.cancel_request(requests[2]).await.is_err());
    f.driver
        .release_resource(delta.allocated_containers[0].id)
        .await?;
    let delta = f.driver.heartbeat().await?;
    assert_eq!(delta.allocated_containers.len(), 1);
    assert_eq!(delta.allocated_containers[0].request_id, requests[3]);
    assert!(f.driver.pending_requests().is_empty());
    assert_eq!(f.driver.active_containers().len(), 2);
    assert_eq!(f.available().await?, ResourceSpec::default());
    Ok(())
}

#[tokio::test]
async fn successful_exit_retires_demand_and_duplicate_exit_is_rejected() -> Result<()> {
    let mut f = Fixture::running(1).await?;
    let id = f.allocate_worker().await?;
    f.am.complete_container(id, 0, "done")?;
    assert!(f.am.complete_container(id, 7, "duplicate").is_err());
    let completed = f.driver.heartbeat().await?.completed_containers;
    assert_eq!(completed[0].exit_status, ContainerExitStatus::Success);
    assert_eq!(completed[0].diagnostics, "done");
    assert!(f.driver.active_containers().is_empty());
    assert!(f.driver.pending_requests().is_empty());
    assert_eq!(f.driver.failed_containers(), 0);
    assert!(f.driver.is_running());
    Ok(())
}

#[tokio::test]
async fn repeated_preemption_replaces_workers_without_charging_the_budget() -> Result<()> {
    let mut f = Fixture::running(1).await?;
    let mut id = f.allocate_worker().await?;
    for _ in 0..3 {
        f.am.complete_container(id, -102, "preempted by scheduler")?;
        let delta = f.driver.heartbeat().await?;
        assert_eq!(
            delta.completed_containers[0].exit_status,
            ContainerExitStatus::Preempted
        );
        assert_eq!(f.driver.failed_containers(), 0);
        assert_eq!(f.driver.pending_requests().len(), 1);
        let replacement = f.driver.heartbeat().await?.allocated_containers.remove(0);
        assert_eq!(replacement.resource, WORKER);
        assert_eq!(replacement.node_label.as_deref(), Some("tm-label"));
        assert_ne!(replacement.id, id);
        id = replacement.id;
    }
    assert_eq!(f.driver.active_containers().len(), 1);
    assert_eq!(
        f.rm.get_application_report(f.id).await?.state,
        YarnApplicationState::Running
    );
    Ok(())
}

#[tokio::test]
async fn abnormal_exit_retries_then_oom_at_threshold_stops_all_demand() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    let first = f.allocate_worker().await?;
    f.am.complete_container(first, 13, "process crash")?;
    let delta = f.driver.heartbeat().await?;
    assert_eq!(
        delta.completed_containers[0].exit_status,
        ContainerExitStatus::Failed(13)
    );
    assert_eq!(f.driver.failed_containers(), 1);
    assert_eq!(f.am.pending_requests(f.id)?[0].resource, WORKER);
    let replacement = f.driver.heartbeat().await?.allocated_containers[0].id;
    assert_ne!(first, replacement);
    let other = f.allocate_worker().await?;
    f.driver.request_resource(WORKER).await?;
    f.am.complete_container(replacement, -104, "physical memory limit")?;
    // This heartbeat can also grant the queued request. Failure must release
    // both that fresh grant and the still-running second worker.
    let error = f.driver.heartbeat().await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::State);
    assert!(error.message.contains("OutOfMemory"));
    assert!(error.message.contains("physical memory limit"));
    assert_eq!(f.driver.failed_containers(), 2);
    assert!(!f.driver.is_running());
    assert!(f.driver.active_containers().is_empty() && f.driver.pending_requests().is_empty());
    assert!(f.am.pending_requests(f.id)?.is_empty());
    assert!(f.am.launch_context(other).is_err());
    assert!(f.driver.heartbeat().await.is_err());
    assert!(f.driver.request_resource(WORKER).await.is_err());
    let report = f.rm.get_application_report(f.id).await?;
    assert_eq!(report.state, YarnApplicationState::Failed);
    assert_eq!(report.diagnostics, error.message);
    assert_eq!(f.available().await?, CAPACITY);
    Ok(())
}

#[tokio::test]
async fn oom_replacement_preserves_nondefault_worker_shape() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    let small = ResourceSpec::new(768, 1);
    f.driver.request_resource(small).await?;
    let id = f.driver.heartbeat().await?.allocated_containers[0].id;
    f.am.complete_container(id, -103, "virtual memory limit")?;
    let delta = f.driver.heartbeat().await?;
    assert_eq!(
        delta.completed_containers[0].exit_status,
        ContainerExitStatus::OutOfMemory
    );
    assert_eq!(f.driver.failed_containers(), 1);
    assert_eq!(f.am.pending_requests(f.id)?[0].resource, small);
    assert_eq!(
        f.driver.heartbeat().await?.allocated_containers[0].resource,
        small
    );
    Ok(())
}

#[tokio::test]
async fn failed_node_manager_launch_is_released_and_retried_once() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    f.am.fail_next_start("bad node")?;
    let id = f.allocate_worker().await?;
    assert!(f.am.launch_context(id).is_err());
    assert_eq!(f.driver.failed_containers(), 1);
    assert!(f.driver.active_containers().is_empty());
    assert_eq!(f.am.pending_requests(f.id)?.len(), 1);
    assert_eq!(f.available().await?, ResourceSpec::new(4096, 4));
    let delta = f.driver.heartbeat().await?;
    assert_eq!(
        delta.completed_containers[0].exit_status,
        ContainerExitStatus::Released
    );
    assert_eq!(delta.allocated_containers.len(), 1);
    assert_eq!(f.driver.failed_containers(), 1);
    assert_eq!(f.driver.active_containers().len(), 1);
    assert!(f.driver.pending_requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn release_racing_a_failure_does_not_resurrect_cancelled_demand() -> Result<()> {
    let mut f = Fixture::running(1).await?;
    let id = f.allocate_worker().await?;
    f.am.complete_container(id, 1, "late failure")?;
    f.driver.release_resource(id).await?;
    f.driver.heartbeat().await?;
    assert!(f.driver.pending_requests().is_empty());
    assert_eq!(f.driver.failed_containers(), 0);
    assert!(f.driver.is_running());
    Ok(())
}

#[tokio::test]
async fn excess_allocations_are_returned_and_never_started() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    f.am.request_container(
        f.id,
        ContainerRequest {
            request_id: 999,
            resource: WORKER,
            node_label: None,
        },
    )
    .await?;
    let id = f.driver.heartbeat().await?.allocated_containers[0].id;
    assert!(f.am.launch_context(id).is_err());
    assert!(f.driver.active_containers().is_empty());
    assert_eq!(f.available().await?, ResourceSpec::new(4096, 4));
    f.driver.heartbeat().await?;
    assert_eq!(f.driver.failed_containers(), 0);
    Ok(())
}

#[tokio::test]
async fn client_kill_fences_the_driver_and_reclaims_its_whole_queue() -> Result<()> {
    let mut f = Fixture::running(2).await?;
    f.allocate_worker().await?;
    f.driver.request_resource(WORKER).await?;
    f.rm.kill_application(f.id).await?;
    assert_eq!(
        f.driver.heartbeat().await.unwrap_err().code(),
        ErrorCode::Fencing
    );
    assert!(!f.driver.is_running());
    assert!(f.driver.pending_requests().is_empty() && f.driver.active_containers().is_empty());
    assert_eq!(f.available().await?, CAPACITY);
    assert_eq!(
        f.rm.get_application_report(f.id).await?.state,
        YarnApplicationState::Killed
    );
    Ok(())
}

#[tokio::test]
async fn stale_am_cannot_consume_allocations_or_finish_a_new_attempt() -> Result<()> {
    let rm = Arc::new(MockYarnClient::new());
    let options = YarnConfigOptions {
        staging_directory: Some("mem://test/recovery".into()),
        application_attempts: 2,
        node_label: Some("inherited".into()),
        ..Default::default()
    };
    let descriptor = YarnClusterDescriptor::new(
        options.clone(),
        rm.clone(),
        Arc::new(FileSystemRegistry::new()),
    )?;
    let id = descriptor.deploy_session_cluster().await?.application_id;
    let submission = rm.submission_context(id)?;
    let old_am = Arc::new(rm.amrm_client());
    let mut old_driver =
        YarnResourceManagerDriver::new(old_am.clone(), options.clone(), &submission)?;
    old_driver.initialize("http://am1").await?;
    old_driver.request_resource(WORKER).await?;
    rm.fail_application_master(id, 10, "lost")?;
    let new_am = Arc::new(rm.amrm_client());
    let mut new_driver = YarnResourceManagerDriver::new(new_am, options, &submission)?;
    new_driver.initialize("http://am2").await?;
    new_driver.request_resource(WORKER).await?;
    assert_eq!(
        old_driver.heartbeat().await.unwrap_err().code(),
        ErrorCode::Fencing
    );
    assert!(old_am
        .unregister_application_master(id, YarnApplicationState::Failed, "stale")
        .await
        .is_err());
    let allocation = new_driver.heartbeat().await?.allocated_containers.remove(0);
    assert_eq!(allocation.node_label.as_deref(), Some("inherited"));
    assert_eq!(allocation.id.attempt, 2);
    assert!(old_am.release_container(allocation.id).await.is_err());
    assert_eq!(
        rm.get_application_report(id).await?.state,
        YarnApplicationState::Running
    );
    assert_eq!(new_driver.active_containers().len(), 1);
    Ok(())
}
