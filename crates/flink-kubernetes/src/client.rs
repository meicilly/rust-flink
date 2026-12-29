//! Namespace-scoped Kubernetes API and a deterministic in-memory implementation.

mod memory_watch;

use crate::{fenced, model::*, state_error, KubernetesWatch};
use memory_watch::MemoryWatch;
use rh_common_error::Result;
use std::{
    collections::{btree_map::Entry, BTreeMap},
    sync::{Mutex, MutexGuard},
};

/// Creates return the persisted object (including UID and resourceVersion).
/// Missing reads return `None`, and deletes are idempotent. Label selectors are
/// conjunctions of equality tests. An empty selector matches the whole namespace.
pub trait KubernetesClient: Send + Sync {
    fn create_deployment(&self, deployment: Deployment) -> Result<Deployment>;
    fn get_deployment(&self, namespace: &str, name: &str) -> Result<Option<Deployment>>;
    fn delete_deployment(&self, namespace: &str, name: &str) -> Result<()>;

    fn create_service(&self, service: Service) -> Result<Service>;
    fn get_service(&self, namespace: &str, name: &str) -> Result<Option<Service>>;
    fn list_services(&self, namespace: &str) -> Result<Vec<Service>>;
    fn delete_service(&self, namespace: &str, name: &str) -> Result<()>;

    fn create_pod(&self, pod: Pod) -> Result<Pod>;
    fn get_pod(&self, namespace: &str, name: &str) -> Result<Option<Pod>>;
    fn list_pods(&self, namespace: &str, selector: &Labels) -> Result<Vec<Pod>>;
    fn delete_pod(&self, namespace: &str, name: &str) -> Result<()>;

    fn create_config_map(&self, map: ConfigMap) -> Result<ConfigMap>;
    fn get_config_map(&self, namespace: &str, name: &str) -> Result<Option<ConfigMap>>;
    fn list_config_maps(&self, namespace: &str, selector: &Labels) -> Result<Vec<ConfigMap>>;
    /// Atomic compare-and-swap. Stale or absent versions must fail with
    /// `ErrorCode::Fencing`, including after a delete and re-create.
    fn update_config_map(&self, map: ConfigMap) -> Result<ConfigMap>;
    fn delete_config_map(&self, namespace: &str, name: &str) -> Result<()>;

    // Defaults keep existing external implementations source compatible.
    fn list_deployments(&self, _namespace: &str) -> Result<Vec<Deployment>> {
        Err(state_error("Deployment listing unsupported"))
    }
    fn update_deployment(&self, _deployment: Deployment) -> Result<Deployment> {
        Err(state_error("Deployment update unsupported"))
    }
    fn update_service(&self, _service: Service) -> Result<Service> {
        Err(state_error("Service update unsupported"))
    }
    fn update_pod(&self, _pod: Pod) -> Result<Pod> {
        Err(state_error("Pod update unsupported"))
    }
    fn create_lease(&self, _lease: Lease) -> Result<Lease> {
        Err(state_error("Lease creation unsupported"))
    }
    fn get_lease(&self, _namespace: &str, _name: &str) -> Result<Option<Lease>> {
        Err(state_error("Lease lookup unsupported"))
    }
    fn list_leases(&self, _namespace: &str) -> Result<Vec<Lease>> {
        Err(state_error("Lease listing unsupported"))
    }
    /// Replace only the observed version. Missing and stale versions are fenced.
    fn update_lease(&self, _lease: Lease) -> Result<Lease> {
        Err(state_error("Lease update unsupported"))
    }
    fn delete_lease(&self, _namespace: &str, _name: &str) -> Result<()> {
        Err(state_error("Lease deletion unsupported"))
    }

    /// Start after the supplied opaque version, or include the current state
    /// as Added events if no version is supplied.
    fn watch_pods(
        &self,
        _namespace: &str,
        _selector: &Labels,
        _resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<Pod>> {
        Err(state_error("Pod watch unsupported"))
    }
    fn watch_config_maps(
        &self,
        _namespace: &str,
        _selector: &Labels,
        _resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<ConfigMap>> {
        Err(state_error("ConfigMap watch unsupported"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PodEvent {
    Added(Pod),
    Modified(Pod),
    Deleted(Pod),
}

type Key = (String, String);
type Objects<T> = BTreeMap<Key, T>;

fn key(namespace: &str, name: &str) -> Key {
    (namespace.into(), name.into())
}

fn insert<T: Clone>(objects: &mut Objects<T>, key: Key, object: T) -> Result<T> {
    match objects.entry(key) {
        Entry::Vacant(entry) => Ok(entry.insert(object).clone()),
        Entry::Occupied(entry) => {
            let (namespace, name) = entry.key();
            Err(state_error(format!("{namespace}/{name} already exists")))
        }
    }
}

#[derive(Default)]
struct State {
    revision: u64,
    deployments: Objects<Deployment>,
    services: Objects<Service>,
    pods: Objects<Pod>,
    config_maps: Objects<ConfigMap>,
    leases: Objects<Lease>,
    pod_watch: MemoryWatch<Pod>,
    map_watch: MemoryWatch<ConfigMap>,
    events: Vec<PodEvent>,
}

impl State {
    fn update_pod(&mut self, pod: Pod) -> Result<Pod> {
        let (old, pod) = self.replace(pod, |s| &mut s.pods)?;
        self.pod_watch
            .publish(self.revision, Some(old), Some(pod.clone()));
        self.events.push(PodEvent::Modified(pod.clone()));
        Ok(pod)
    }

    fn version(&mut self) -> Result<String> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| state_error("revision exhausted"))?;
        Ok(self.revision.to_string())
    }

    fn replace<T: Resource>(
        &mut self,
        mut object: T,
        objects: fn(&mut State) -> &mut Objects<T>,
    ) -> Result<(T, T)> {
        let meta = object.metadata();
        let key = key(&meta.namespace, &meta.name);
        let current = objects(self)
            .get(&key)
            .ok_or_else(|| fenced(format!("{} was deleted", T::kind())))?;
        if meta.resource_version.is_none()
            || meta.resource_version != current.metadata().resource_version
            || meta.uid != current.metadata().uid
        {
            return Err(fenced(format!(
                "stale {} {}/{}",
                T::kind(),
                meta.namespace,
                meta.name
            )));
        }
        object.metadata_mut().resource_version = Some(self.version()?);
        let old = objects(self).insert(key, object.clone()).unwrap();
        Ok((old, object))
    }

    fn assign_identity(&mut self, meta: &mut ObjectMeta) -> Result<Key> {
        if meta.namespace.is_empty() || meta.name.is_empty() {
            return Err(state_error("resource name and namespace are required"));
        }
        let version = self.version()?;
        meta.uid = Some(format!("uid-{version}"));
        meta.resource_version = Some(version);
        Ok(key(&meta.namespace, &meta.name))
    }
}

/// All reads, mutations, and their watch events are linearized by the same lock.
/// The client does not synthesize scheduler activity or garbage collection.
#[derive(Default)]
pub struct InMemoryKubernetesClient {
    state: Mutex<State>,
}

impl InMemoryKubernetesClient {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| state_error("Kubernetes client lock poisoned"))
    }

    pub fn simulate_pod_failure(&self, namespace: &str, name: &str) -> Result<()> {
        let mut state = self.lock()?;
        let mut pod = state
            .pods
            .get(&key(namespace, name))
            .ok_or_else(|| state_error(format!("pod {namespace}/{name} not found")))?
            .clone();
        pod.status = Some(PodStatus {
            phase: PodPhase::Failed,
        });
        state.update_pod(pod)?;
        Ok(())
    }

    pub fn drain_pod_events(&self) -> Result<Vec<PodEvent>> {
        Ok(std::mem::take(&mut self.lock()?.events))
    }
}

impl KubernetesClient for InMemoryKubernetesClient {
    fn create_deployment(&self, mut deployment: Deployment) -> Result<Deployment> {
        let mut state = self.lock()?;
        let key = state.assign_identity(&mut deployment.metadata)?;
        insert(&mut state.deployments, key, deployment)
    }

    fn get_deployment(&self, namespace: &str, name: &str) -> Result<Option<Deployment>> {
        Ok(self.lock()?.deployments.get(&key(namespace, name)).cloned())
    }

    fn delete_deployment(&self, namespace: &str, name: &str) -> Result<()> {
        self.lock()?.deployments.remove(&key(namespace, name));
        Ok(())
    }

    fn create_service(&self, mut service: Service) -> Result<Service> {
        let mut state = self.lock()?;
        let key = state.assign_identity(&mut service.metadata)?;
        insert(&mut state.services, key, service)
    }

    fn get_service(&self, namespace: &str, name: &str) -> Result<Option<Service>> {
        Ok(self.lock()?.services.get(&key(namespace, name)).cloned())
    }

    fn list_services(&self, namespace: &str) -> Result<Vec<Service>> {
        Ok(self
            .lock()?
            .services
            .values()
            .filter(|s| s.metadata.namespace == namespace)
            .cloned()
            .collect())
    }

    fn delete_service(&self, namespace: &str, name: &str) -> Result<()> {
        self.lock()?.services.remove(&key(namespace, name));
        Ok(())
    }

    fn create_pod(&self, mut pod: Pod) -> Result<Pod> {
        let mut state = self.lock()?;
        let key = state.assign_identity(&mut pod.metadata)?;
        let pod = insert(&mut state.pods, key, pod)?;
        let revision = state.revision;
        state.pod_watch.publish(revision, None, Some(pod.clone()));
        state.events.push(PodEvent::Added(pod.clone()));
        Ok(pod)
    }

    fn get_pod(&self, namespace: &str, name: &str) -> Result<Option<Pod>> {
        Ok(self.lock()?.pods.get(&key(namespace, name)).cloned())
    }

    fn list_pods(&self, namespace: &str, selector: &Labels) -> Result<Vec<Pod>> {
        Ok(self
            .lock()?
            .pods
            .values()
            .filter(|p| p.metadata.namespace == namespace && p.metadata.matches(selector))
            .cloned()
            .collect())
    }

    fn delete_pod(&self, namespace: &str, name: &str) -> Result<()> {
        let mut state = self.lock()?;
        if let Some(pod) = state.pods.remove(&key(namespace, name)) {
            state.version()?;
            let revision = state.revision;
            state.pod_watch.publish(revision, Some(pod.clone()), None);
            state.events.push(PodEvent::Deleted(pod));
        }
        Ok(())
    }

    fn create_config_map(&self, mut map: ConfigMap) -> Result<ConfigMap> {
        let mut state = self.lock()?;
        let key = state.assign_identity(&mut map.metadata)?;
        let map = insert(&mut state.config_maps, key, map)?;
        let revision = state.revision;
        state.map_watch.publish(revision, None, Some(map.clone()));
        Ok(map)
    }

    fn get_config_map(&self, namespace: &str, name: &str) -> Result<Option<ConfigMap>> {
        Ok(self.lock()?.config_maps.get(&key(namespace, name)).cloned())
    }

    fn list_config_maps(&self, namespace: &str, selector: &Labels) -> Result<Vec<ConfigMap>> {
        Ok(self
            .lock()?
            .config_maps
            .values()
            .filter(|m| m.metadata.namespace == namespace && m.metadata.matches(selector))
            .cloned()
            .collect())
    }

    fn update_config_map(&self, map: ConfigMap) -> Result<ConfigMap> {
        let mut state = self.lock()?;
        let (old, map) = state.replace(map, |s| &mut s.config_maps)?;
        let revision = state.revision;
        state
            .map_watch
            .publish(revision, Some(old), Some(map.clone()));
        Ok(map)
    }

    fn delete_config_map(&self, namespace: &str, name: &str) -> Result<()> {
        let mut state = self.lock()?;
        if let Some(map) = state.config_maps.remove(&key(namespace, name)) {
            state.version()?;
            let revision = state.revision;
            state.map_watch.publish(revision, Some(map), None);
        }
        Ok(())
    }

    fn list_deployments(&self, namespace: &str) -> Result<Vec<Deployment>> {
        Ok(self
            .lock()?
            .deployments
            .values()
            .filter(|d| d.metadata.namespace == namespace)
            .cloned()
            .collect())
    }

    fn update_deployment(&self, deployment: Deployment) -> Result<Deployment> {
        Ok(self.lock()?.replace(deployment, |s| &mut s.deployments)?.1)
    }

    fn update_service(&self, service: Service) -> Result<Service> {
        Ok(self.lock()?.replace(service, |s| &mut s.services)?.1)
    }

    fn update_pod(&self, pod: Pod) -> Result<Pod> {
        self.lock()?.update_pod(pod)
    }

    fn create_lease(&self, mut lease: Lease) -> Result<Lease> {
        let mut state = self.lock()?;
        let key = state.assign_identity(&mut lease.metadata)?;
        // A Lease create is itself an election CAS. Existing resource types
        // keep their original in-memory duplicate-create error category.
        insert(&mut state.leases, key, lease).map_err(|conflict| fenced(conflict.message))
    }

    fn get_lease(&self, namespace: &str, name: &str) -> Result<Option<Lease>> {
        Ok(self.lock()?.leases.get(&key(namespace, name)).cloned())
    }

    fn list_leases(&self, namespace: &str) -> Result<Vec<Lease>> {
        Ok(self
            .lock()?
            .leases
            .values()
            .filter(|l| l.metadata.namespace == namespace)
            .cloned()
            .collect())
    }

    fn update_lease(&self, lease: Lease) -> Result<Lease> {
        Ok(self.lock()?.replace(lease, |s| &mut s.leases)?.1)
    }

    fn delete_lease(&self, namespace: &str, name: &str) -> Result<()> {
        self.lock()?.leases.remove(&key(namespace, name));
        Ok(())
    }

    fn watch_pods(
        &self,
        namespace: &str,
        selector: &Labels,
        resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<Pod>> {
        let state = &mut *self.lock()?;
        state.pod_watch.subscribe(
            namespace,
            selector,
            resource_version,
            state.revision,
            &state.pods,
        )
    }

    fn watch_config_maps(
        &self,
        namespace: &str,
        selector: &Labels,
        resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<ConfigMap>> {
        let state = &mut *self.lock()?;
        state.map_watch.subscribe(
            namespace,
            selector,
            resource_version,
            state.revision,
            &state.config_maps,
        )
    }
}
