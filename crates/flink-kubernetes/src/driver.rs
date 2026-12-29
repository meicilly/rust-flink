//! TaskManager allocation and reconciliation across ResourceManager attempts.

use crate::{
    descriptor::jobmanager, fenced, kube_call, manifest::*, state_error, FlinkKubeClient,
    KubernetesClient, KubernetesConfigOptions, KubernetesPodsWatcher, KubernetesWatchHandle,
    OwnerReference, Pod, PodEvent,
};
use rh_common_error::Result;
use std::{collections::BTreeMap, sync::Arc};
use tokio::{
    sync::{mpsc, Mutex},
    task::JoinHandle,
};

/// As in native Flink, the worker's resource ID is its Pod name.
pub type WorkerId = String;

struct Attempt<W> {
    owner: OwnerReference,
    number: u64,
    last_index: u64,
    workers: BTreeMap<WorkerId, W>,
}

impl<W> Attempt<W> {
    fn start(
        options: &KubernetesConfigOptions,
        client: &dyn KubernetesClient,
        mut previous: impl FnMut(&Pod) -> Result<Option<W>>,
    ) -> Result<Self> {
        options.validate()?;
        let ns = &options.namespace;
        let id = &options.cluster_id;
        let owner = jobmanager(client, ns, id)?.owner_reference()?;
        let prefix = format!("{id}-taskmanager-");
        let mut max_attempt = 0;
        let mut workers = BTreeMap::new();
        for pod in client.list_pods(ns, &selector(id, TASKMANAGER))? {
            if !pod.metadata.owned_by(&owner) {
                continue;
            }
            let name = &pod.metadata.name;
            let Some((attempt, index)) = name.strip_prefix(&prefix).and_then(|s| s.split_once('-'))
            else {
                continue;
            };
            let (Ok(number), Ok(_)) = (attempt.parse::<u64>(), index.parse::<u64>()) else {
                continue;
            };
            max_attempt = max_attempt.max(number);
            if let Some(worker) = previous(&pod)? {
                workers.insert(name.clone(), worker);
            }
        }
        Ok(Self {
            owner,
            number: max_attempt
                .checked_add(1)
                .ok_or_else(|| state_error("attempt number exhausted"))?,
            last_index: 0,
            workers,
        })
    }

    fn create(
        &mut self,
        options: &KubernetesConfigOptions,
        client: &dyn KubernetesClient,
        worker: WorkerSpec,
    ) -> Result<Pod> {
        let jm = jobmanager(client, &options.namespace, &options.cluster_id)?;
        if jm.owner_reference()? != self.owner {
            return Err(fenced("JobManager Deployment has been replaced"));
        }
        let index = self
            .last_index
            .checked_add(1)
            .ok_or_else(|| state_error("worker index exhausted"))?;
        let spec = build_taskmanager_pod(options, &jm, self.number, index, worker)?;
        // A name conflict, or a lost response after creation, must not make the
        // next request repeat the same Pod name indefinitely.
        self.last_index = index;
        client.create_pod(spec)
    }
}

pub struct KubernetesResourceManagerDriver {
    options: KubernetesConfigOptions,
    client: Arc<dyn KubernetesClient>,
    /// The synchronous scheduler only needs each worker's UID to report losses.
    attempt: Option<Attempt<String>>,
}

impl KubernetesResourceManagerDriver {
    pub fn new(options: KubernetesConfigOptions, client: Arc<dyn KubernetesClient>) -> Self {
        Self {
            options,
            client,
            attempt: None,
        }
    }

    /// Start a new attempt with a background TaskManager watch. Previous
    /// attempts reserve their names but only workers requested through this
    /// handle are automatically replaced.
    pub async fn from_flink_kube_client(
        options: KubernetesConfigOptions,
        client: Arc<dyn FlinkKubeClient>,
    ) -> Result<AsyncKubernetesResourceManagerDriver> {
        let (state, watcher) = kube_call(client.clone(), move |client| {
            let attempt = Attempt::start(&options, client, |_| Ok(None))?;
            let watcher = KubernetesPodsWatcher::subscribe(
                client,
                &options.namespace,
                &selector(&options.cluster_id, TASKMANAGER),
                None,
            )?;
            Ok((WatchedWorkers { options, attempt }, watcher))
        })
        .await?;
        let pool = WorkerPool {
            client,
            state: Arc::new(Mutex::new(state)),
        };
        let watch = watcher.handle();
        let (events, replacements) = mpsc::unbounded_channel();
        let task = tokio::spawn(pool.clone().watch(watcher, events));
        Ok(AsyncKubernetesResourceManagerDriver {
            pool,
            watch,
            task: Some(task),
            replacements,
        })
    }

    /// Adopt live workers, or remove previous workers when starting fresh.
    /// Both paths advance past the largest previous attempt, including failed Pods.
    pub fn initialize(&mut self, recover_previous_workers: bool) -> Result<Vec<WorkerId>> {
        if self.attempt.is_some() {
            return Err(state_error("ResourceManager already initialized"));
        }
        let client = self.client.as_ref();
        let attempt = Attempt::start(&self.options, client, |pod| {
            if recover_previous_workers && !pod.is_terminated() {
                Ok(Some(pod_uid(pod)?.to_owned()))
            } else {
                client.delete_pod(&self.options.namespace, &pod.metadata.name)?;
                Ok(None)
            }
        })?;
        let recovered = attempt.workers.keys().cloned().collect();
        self.attempt = Some(attempt);
        Ok(recovered)
    }

    pub fn request_resource(&mut self, worker: WorkerSpec) -> Result<Pod> {
        let attempt = self.attempt.as_mut().ok_or_else(not_running)?;
        let pod = attempt.create(&self.options, self.client.as_ref(), worker)?;
        attempt
            .workers
            .insert(pod.metadata.name.clone(), pod_uid(&pod)?.to_owned());
        Ok(pod)
    }

    pub fn release_resource(&mut self, worker_id: &str) -> Result<()> {
        self.on_pod_terminated(worker_id)?;
        Ok(())
    }

    /// Process a terminal event once. A release, duplicate event or a later
    /// reconciliation of an already reported worker does not report another loss.
    pub fn on_pod_terminated(&mut self, worker_id: &str) -> Result<Option<WorkerId>> {
        let attempt = self.attempt.as_mut().ok_or_else(not_running)?;
        let Some(uid) = attempt.workers.get(worker_id) else {
            return Ok(None);
        };
        let ns = &self.options.namespace;
        if let Some(pod) = self.client.get_pod(ns, worker_id)? {
            if pod_uid(&pod)? == uid {
                self.client.delete_pod(ns, worker_id)?;
            }
        }
        attempt.workers.remove(worker_id);
        Ok(Some(worker_id.into()))
    }

    /// Reconcile a watch gap. The scheduler can request replacements for the
    /// returned workers using the current resource requirements.
    pub fn reconcile_pods(&mut self) -> Result<Vec<WorkerId>> {
        let attempt = self.attempt.as_mut().ok_or_else(not_running)?;
        let ns = &self.options.namespace;
        let labels = selector(&self.options.cluster_id, TASKMANAGER);
        let pods = self.client.list_pods(ns, &labels)?;
        let by_name: BTreeMap<_, _> = pods.iter().map(|p| (&p.metadata.name, p)).collect();
        let mut terminated = Vec::new();
        for (name, uid) in &attempt.workers {
            if let Some(pod) = by_name.get(name) {
                if pod_uid(pod)? == uid {
                    if !pod.is_terminated() {
                        continue;
                    }
                    self.client.delete_pod(ns, name)?;
                }
            }
            terminated.push(name.clone());
        }
        // Only forget reported IDs once all deletions succeeded, so a retry
        // after an API error still reports previously deleted Pods.
        for name in &terminated {
            attempt.workers.remove(name);
        }
        Ok(terminated)
    }

    /// Stop local management. Live Pods remain available to the next attempt.
    /// Explicit release or cluster teardown removes them from Kubernetes.
    pub fn terminate(&mut self) -> Result<()> {
        self.attempt = None;
        Ok(())
    }
}

/// A successfully persisted replacement and the exact Pod it superseded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerReplacement {
    pub previous_worker_id: WorkerId,
    pub previous_uid: String,
    pub replacement: Pod,
}

/// The watch runs independently of the consumer of replacement events.
/// Dropping the driver stops the watch and leaves Pods available for recovery.
pub struct AsyncKubernetesResourceManagerDriver {
    pool: WorkerPool,
    watch: KubernetesWatchHandle,
    task: Option<JoinHandle<()>>,
    replacements: mpsc::UnboundedReceiver<Result<WorkerReplacement>>,
}

impl AsyncKubernetesResourceManagerDriver {
    pub fn watch_handle(&self) -> KubernetesWatchHandle {
        self.watch.clone()
    }

    pub async fn request_resource(&self, worker: WorkerSpec) -> Result<Pod> {
        if self.watch.is_closed() {
            return Err(not_running());
        }
        self.pool
            .call(move |state, client| state.request(client, worker))
            .await
    }

    /// A deliberate release removes the worker before its DELETED event
    /// can be processed by the watcher.
    pub async fn release_resource(&self, worker_id: &str) -> Result<()> {
        let name = worker_id.to_owned();
        self.pool
            .call(move |state, client| {
                if let Some(worker) = state.attempt.workers.get(&name) {
                    state.delete_if_owned(client, &name, &worker.uid)?;
                    state.attempt.workers.remove(&name);
                }
                Ok(())
            })
            .await
    }

    /// Return replacements in commit order, surfacing API and watch errors.
    /// Once the watcher has stopped and the queue is empty this returns None.
    pub async fn next_replacement(&mut self) -> Result<Option<WorkerReplacement>> {
        self.replacements.recv().await.transpose()
    }

    /// Stop reconciliation before collecting all TaskManagers of the original
    /// Deployment, including workers left by previous attempts. Safe to retry.
    pub async fn shutdown_and_cleanup(&mut self) -> Result<()> {
        self.watch.close();
        if let Some(task) = self.task.take() {
            task.await
                .map_err(|e| state_error(format!("Pod watch task failed: {e}")))?;
        }
        self.pool.call(WatchedWorkers::cleanup).await
    }
}

impl Drop for AsyncKubernetesResourceManagerDriver {
    fn drop(&mut self) {
        self.watch.close();
    }
}

#[derive(Clone)]
struct WorkerPool {
    client: Arc<dyn FlinkKubeClient>,
    state: Arc<Mutex<WatchedWorkers>>,
}

impl WorkerPool {
    // Acquire asynchronously, then move the guard into the blocking operation.
    // A watch event cannot race ahead of a POST acknowledgement or release,
    // even when the task awaiting the operation is cancelled.
    async fn call<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut WatchedWorkers, &dyn FlinkKubeClient) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut state = self.state.clone().lock_owned().await;
        kube_call(self.client.clone(), move |client| op(&mut state, client)).await
    }

    async fn watch(
        self,
        mut watcher: KubernetesPodsWatcher,
        events: mpsc::UnboundedSender<Result<WorkerReplacement>>,
    ) {
        loop {
            let pod = match watcher.recv().await {
                Ok(Some(PodEvent::Added(pod) | PodEvent::Modified(pod))) => {
                    if !pod.is_terminated() {
                        continue;
                    }
                    pod
                }
                Ok(Some(PodEvent::Deleted(pod))) => pod,
                Ok(None) => break,
                Err(error) => {
                    let _ = events.send(Err(error));
                    break;
                }
            };
            let result = self
                .call(move |state, client| state.replace(client, pod))
                .await;
            if let Some(event) = result.transpose() {
                if events.send(event).is_err() {
                    break;
                }
            }
        }
    }
}

struct TrackedWorker {
    uid: String,
    spec: WorkerSpec,
}

struct WatchedWorkers {
    options: KubernetesConfigOptions,
    attempt: Attempt<TrackedWorker>,
}

impl WatchedWorkers {
    fn owns(&self, pod: &Pod) -> bool {
        pod.metadata.namespace == self.options.namespace
            && pod
                .metadata
                .matches(&selector(&self.options.cluster_id, TASKMANAGER))
            && pod.metadata.owned_by(&self.attempt.owner)
    }

    fn request(&mut self, client: &dyn FlinkKubeClient, spec: WorkerSpec) -> Result<Pod> {
        let pod = self.attempt.create(&self.options, client, spec)?;
        let uid = pod_uid(&pod)?;
        if uid.is_empty() || !self.owns(&pod) {
            return Err(fenced("invalid TaskManager Pod creation acknowledgement"));
        }
        self.attempt.workers.insert(
            pod.metadata.name.clone(),
            TrackedWorker {
                uid: uid.into(),
                spec,
            },
        );
        Ok(pod)
    }

    fn delete_if_owned(&self, client: &dyn FlinkKubeClient, name: &str, uid: &str) -> Result<()> {
        let ns = &self.options.namespace;
        // The client deletes by name. Recheck the live object's identity and
        // ownership immediately before deleting a watch or list observation.
        if uid.is_empty() {
            return Err(state_error("refusing to delete a Pod with an empty UID"));
        }
        let Some(current) = client.get_pod(ns, name)? else {
            return Ok(());
        };
        if current.metadata.name == name
            && current.metadata.uid.as_deref() == Some(uid)
            && self.owns(&current)
        {
            client.delete_pod(ns, name)?;
        }
        Ok(())
    }

    fn replace(
        &mut self,
        client: &dyn FlinkKubeClient,
        pod: Pod,
    ) -> Result<Option<WorkerReplacement>> {
        let name = pod.metadata.name;
        let Some(uid) = pod.metadata.uid else {
            return Ok(None);
        };
        let Some(worker) = self.attempt.workers.get(&name) else {
            return Ok(None);
        };
        if uid != worker.uid || pod.metadata.namespace != self.options.namespace {
            return Ok(None);
        }
        let spec = worker.spec;
        self.delete_if_owned(client, &name, &uid)?;
        // Consume the loss before POST. Even a lost creation response must
        // not let a duplicate event trigger a second replacement.
        self.attempt.workers.remove(&name);
        let replacement = self.request(client, spec)?;
        Ok(Some(WorkerReplacement {
            previous_worker_id: name,
            previous_uid: uid,
            replacement,
        }))
    }

    fn cleanup(&mut self, client: &dyn FlinkKubeClient) -> Result<()> {
        let labels = selector(&self.options.cluster_id, TASKMANAGER);
        for pod in client.list_pods(&self.options.namespace, &labels)? {
            if self.owns(&pod) {
                self.delete_if_owned(client, &pod.metadata.name, pod_uid(&pod)?)?;
            }
        }
        self.attempt.workers.clear();
        Ok(())
    }
}

fn pod_uid(pod: &Pod) -> Result<&str> {
    pod.metadata
        .uid
        .as_deref()
        .ok_or_else(|| state_error("persisted Pod has no UID"))
}

fn not_running() -> rh_common_error::RhError {
    state_error("ResourceManager is not initialized")
}
