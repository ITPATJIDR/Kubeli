use crate::commands::resources::{
    allocations_by_node, deployment_to_info, event_to_info, node_to_info, DeploymentInfo,
    EventInfo, NodeInfo, PodInfo,
};
use crate::commands::watch::pod_to_info;
use futures::StreamExt;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Event, Node, Pod};
use kube::api::Api;
use kube::runtime::watcher::{watcher, Config, Event as WatchEvent};
use kube::{Client, ResourceExt};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use tauri::{command, AppHandle, Emitter, State};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

const REFLECTOR_INIT_BATCH_SIZE: usize = 200;

/// Progressive & delta events emitted by `ResourceReflectorStore` on
/// `reflector-pods`, `reflector-deployments`, `reflector-nodes`, `reflector-events`.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "data")]
pub enum ReflectorEvent<T> {
    BatchAdded(Vec<T>),
    Added(T),
    Modified(T),
    Deleted(T),
    Synced(Vec<String>),
    Forbidden,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ReflectorStatus {
    pub active: bool,
    pub synced: bool,
    pub forbidden: bool,
}

#[derive(Default)]
struct ReflectorState {
    generation: u64,
    cancel: Option<CancellationToken>,
    pods: HashMap<String, Pod>,
    pods_active: bool,
    pods_synced: bool,
    pods_forbidden: bool,
    deployments: HashMap<String, DeploymentInfo>,
    deployments_active: bool,
    deployments_synced: bool,
    deployments_forbidden: bool,
    nodes: HashMap<String, Node>,
    nodes_active: bool,
    nodes_synced: bool,
    nodes_forbidden: bool,
    events: HashMap<String, EventInfo>,
    events_active: bool,
    events_synced: bool,
    events_forbidden: bool,
}

/// Rust-side Watch / Reflector store for hot core Kubernetes resources
/// (`Pods`, `Deployments`, `Nodes`, `Events`).
///
/// Serves as the Single Source of Truth: maintains an in-memory map kept
/// up-to-date by background `kube::runtime::watcher` streams and emits
/// progressive `BatchAdded` / delta events directly to the frontend.
pub struct ResourceReflectorStore {
    inner: Arc<RwLock<ReflectorState>>,
}

fn object_key<K: ResourceExt>(obj: &K) -> String {
    if let Some(uid) = obj.meta().uid.as_ref().filter(|u| !u.is_empty()) {
        return uid.clone();
    }
    match obj.namespace() {
        Some(ns) => format!("{}/{}", ns, obj.name_any()),
        None => obj.name_any(),
    }
}

fn is_forbidden_watch_error(err: &kube::runtime::watcher::Error) -> bool {
    matches!(
        err,
        kube::runtime::watcher::Error::InitialListFailed(kube::Error::Api(api_err))
            | kube::runtime::watcher::Error::WatchStartFailed(kube::Error::Api(api_err))
            if api_err.code == 403
    )
}

fn emit_event<T: Serialize + Clone>(
    app: Option<&AppHandle>,
    channel: &str,
    event: &ReflectorEvent<T>,
) {
    if let Some(handle) = app {
        if let Err(err) = handle.emit(channel, event) {
            tracing::debug!("Failed to emit reflector event on {channel}: {err}");
        }
    }
}

impl ResourceReflectorStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(ReflectorState::default())),
        }
    }

    /// Stop any active background reflectors and clear cached maps.
    pub async fn stop(&self) {
        let mut guard = self.inner.write().await;
        if let Some(token) = guard.cancel.take() {
            token.cancel();
        }
        guard.generation += 1;
        guard.pods.clear();
        guard.pods_active = false;
        guard.pods_synced = false;
        guard.pods_forbidden = false;
        guard.deployments.clear();
        guard.deployments_active = false;
        guard.deployments_synced = false;
        guard.deployments_forbidden = false;
        guard.nodes.clear();
        guard.nodes_active = false;
        guard.nodes_synced = false;
        guard.nodes_forbidden = false;
        guard.events.clear();
        guard.events_active = false;
        guard.events_synced = false;
        guard.events_forbidden = false;
    }

    /// Start background reflectors for the newly connected cluster client.
    pub async fn start(&self, client: Client, app: Option<AppHandle>) {
        let (generation, token) = {
            let mut guard = self.inner.write().await;
            if let Some(old) = guard.cancel.take() {
                old.cancel();
            }
            guard.generation += 1;
            let token = CancellationToken::new();
            guard.cancel = Some(token.clone());
            guard.pods.clear();
            guard.pods_active = true;
            guard.pods_synced = false;
            guard.pods_forbidden = false;
            guard.deployments.clear();
            guard.deployments_active = true;
            guard.deployments_synced = false;
            guard.deployments_forbidden = false;
            guard.nodes.clear();
            guard.nodes_active = true;
            guard.nodes_synced = false;
            guard.nodes_forbidden = false;
            guard.events.clear();
            guard.events_active = true;
            guard.events_synced = false;
            guard.events_forbidden = false;
            (guard.generation, token)
        };

        self.spawn_pod_reflector(client.clone(), generation, token.clone(), app.clone());
        self.spawn_deployment_reflector(client.clone(), generation, token.clone(), app.clone());
        self.spawn_node_reflector(client.clone(), generation, token.clone(), app.clone());
        self.spawn_event_reflector(client, generation, token, app);
    }

    pub async fn get_status(&self, resource: &str) -> ReflectorStatus {
        let guard = self.inner.read().await;
        match resource {
            "pods" => ReflectorStatus {
                active: guard.pods_active,
                synced: guard.pods_synced,
                forbidden: guard.pods_forbidden,
            },
            "deployments" => ReflectorStatus {
                active: guard.deployments_active,
                synced: guard.deployments_synced,
                forbidden: guard.deployments_forbidden,
            },
            "nodes" => ReflectorStatus {
                active: guard.nodes_active,
                synced: guard.nodes_synced,
                forbidden: guard.nodes_forbidden,
            },
            "events" => ReflectorStatus {
                active: guard.events_active,
                synced: guard.events_synced,
                forbidden: guard.events_forbidden,
            },
            _ => ReflectorStatus {
                active: false,
                synced: false,
                forbidden: false,
            },
        }
    }

    pub async fn get_pods(&self, namespace: Option<&str>) -> Option<Vec<PodInfo>> {
        let guard = self.inner.read().await;
        if !guard.pods_synced {
            return None;
        }
        let items = guard
            .pods
            .values()
            .filter(|p| namespace.is_none_or(|ns| p.metadata.namespace.as_deref() == Some(ns)))
            .cloned()
            .map(pod_to_info)
            .collect();
        Some(items)
    }

    pub async fn get_deployments(&self, namespace: Option<&str>) -> Option<Vec<DeploymentInfo>> {
        let guard = self.inner.read().await;
        if !guard.deployments_synced {
            return None;
        }
        let items = guard
            .deployments
            .values()
            .filter(|d| namespace.is_none_or(|ns| d.namespace == ns))
            .cloned()
            .collect();
        Some(items)
    }

    pub async fn get_nodes(&self) -> Option<Vec<NodeInfo>> {
        let guard = self.inner.read().await;
        if !guard.nodes_synced {
            return None;
        }
        let allocations = if guard.pods_synced {
            let pod_vec: Vec<Pod> = guard.pods.values().cloned().collect();
            allocations_by_node(&pod_vec)
        } else {
            HashMap::new()
        };
        let items = guard
            .nodes
            .values()
            .cloned()
            .map(|node| {
                let name = node.metadata.name.as_deref().unwrap_or("");
                let alloc = allocations.get(name).copied().unwrap_or_default();
                node_to_info(node, alloc)
            })
            .collect();
        Some(items)
    }

    pub async fn get_events(&self, namespace: Option<&str>) -> Option<Vec<EventInfo>> {
        let guard = self.inner.read().await;
        if !guard.events_synced {
            return None;
        }
        let items = guard
            .events
            .values()
            .filter(|e| namespace.is_none_or(|ns| e.namespace == ns))
            .cloned()
            .collect();
        Some(items)
    }

    fn spawn_pod_reflector(
        &self,
        client: Client,
        generation: u64,
        token: CancellationToken,
        app: Option<AppHandle>,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let api: Api<Pod> = Api::all(client);
            let mut stream = watcher(api, Config::default()).boxed();
            let mut init_buf: Option<HashMap<String, Pod>> = None;
            let mut pending_batch: Vec<PodInfo> = Vec::with_capacity(REFLECTOR_INIT_BATCH_SIZE);

            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    maybe_ev = stream.next() => {
                        let Some(ev) = maybe_ev else { break };
                        match ev {
                            Ok(WatchEvent::Init) => {
                                init_buf = Some(HashMap::new());
                                pending_batch.clear();
                            }
                            Ok(WatchEvent::InitApply(pod)) => {
                                if let Some(buf) = init_buf.as_mut() {
                                    let key = object_key(&pod);
                                    pending_batch.push(pod_to_info(pod.clone()));
                                    buf.insert(key, pod);
                                    if pending_batch.len() >= REFLECTOR_INIT_BATCH_SIZE {
                                        let batch = std::mem::take(&mut pending_batch);
                                        emit_event(app.as_ref(), "reflector-pods", &ReflectorEvent::BatchAdded(batch));
                                    }
                                }
                            }
                            Ok(WatchEvent::InitDone) => {
                                if !pending_batch.is_empty() {
                                    let batch = std::mem::take(&mut pending_batch);
                                    emit_event(app.as_ref(), "reflector-pods", &ReflectorEvent::BatchAdded(batch));
                                }
                                if let Some(buf) = init_buf.take() {
                                    let valid_uids: Vec<String> = buf.keys().cloned().collect();
                                    let mut guard = inner.write().await;
                                    if guard.generation != generation { break; }
                                    guard.pods = buf;
                                    guard.pods_synced = true;
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-pods", &ReflectorEvent::<PodInfo>::Synced(valid_uids));
                                }
                            }
                            Ok(WatchEvent::Apply(pod)) => {
                                let key = object_key(&pod);
                                let info = pod_to_info(pod.clone());
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                let existed = guard.pods.insert(key, pod).is_some();
                                drop(guard);
                                let ev = if existed {
                                    ReflectorEvent::Modified(info)
                                } else {
                                    ReflectorEvent::Added(info)
                                };
                                emit_event(app.as_ref(), "reflector-pods", &ev);
                            }
                            Ok(WatchEvent::Delete(pod)) => {
                                let key = object_key(&pod);
                                let info = pod_to_info(pod);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                guard.pods.remove(&key);
                                drop(guard);
                                emit_event(app.as_ref(), "reflector-pods", &ReflectorEvent::Deleted(info));
                            }
                            Err(err) => {
                                if is_forbidden_watch_error(&err) {
                                    tracing::warn!("Pod reflector disabled (403 Forbidden)");
                                    let mut guard = inner.write().await;
                                    if guard.generation == generation {
                                        guard.pods_active = false;
                                        guard.pods_forbidden = true;
                                    }
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-pods", &ReflectorEvent::<PodInfo>::Forbidden);
                                    break;
                                }
                                tracing::debug!("Pod reflector error: {err}");
                            }
                        }
                    }
                }
            }
        });
    }

    fn spawn_deployment_reflector(
        &self,
        client: Client,
        generation: u64,
        token: CancellationToken,
        app: Option<AppHandle>,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let api: Api<Deployment> = Api::all(client);
            let mut stream = watcher(api, Config::default()).boxed();
            let mut init_buf: Option<HashMap<String, DeploymentInfo>> = None;
            let mut pending_batch: Vec<DeploymentInfo> =
                Vec::with_capacity(REFLECTOR_INIT_BATCH_SIZE);

            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    maybe_ev = stream.next() => {
                        let Some(ev) = maybe_ev else { break };
                        match ev {
                            Ok(WatchEvent::Init) => {
                                init_buf = Some(HashMap::new());
                                pending_batch.clear();
                            }
                            Ok(WatchEvent::InitApply(dep)) => {
                                if let Some(buf) = init_buf.as_mut() {
                                    let key = object_key(&dep);
                                    let info = deployment_to_info(dep);
                                    pending_batch.push(info.clone());
                                    buf.insert(key, info);
                                    if pending_batch.len() >= REFLECTOR_INIT_BATCH_SIZE {
                                        let batch = std::mem::take(&mut pending_batch);
                                        emit_event(app.as_ref(), "reflector-deployments", &ReflectorEvent::BatchAdded(batch));
                                    }
                                }
                            }
                            Ok(WatchEvent::InitDone) => {
                                if !pending_batch.is_empty() {
                                    let batch = std::mem::take(&mut pending_batch);
                                    emit_event(app.as_ref(), "reflector-deployments", &ReflectorEvent::BatchAdded(batch));
                                }
                                if let Some(buf) = init_buf.take() {
                                    let valid_uids: Vec<String> = buf.keys().cloned().collect();
                                    let mut guard = inner.write().await;
                                    if guard.generation != generation { break; }
                                    guard.deployments = buf;
                                    guard.deployments_synced = true;
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-deployments", &ReflectorEvent::<DeploymentInfo>::Synced(valid_uids));
                                }
                            }
                            Ok(WatchEvent::Apply(dep)) => {
                                let key = object_key(&dep);
                                let info = deployment_to_info(dep);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                let existed = guard.deployments.insert(key, info.clone()).is_some();
                                drop(guard);
                                let ev = if existed {
                                    ReflectorEvent::Modified(info)
                                } else {
                                    ReflectorEvent::Added(info)
                                };
                                emit_event(app.as_ref(), "reflector-deployments", &ev);
                            }
                            Ok(WatchEvent::Delete(dep)) => {
                                let key = object_key(&dep);
                                let info = deployment_to_info(dep);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                guard.deployments.remove(&key);
                                drop(guard);
                                emit_event(app.as_ref(), "reflector-deployments", &ReflectorEvent::Deleted(info));
                            }
                            Err(err) => {
                                if is_forbidden_watch_error(&err) {
                                    tracing::warn!("Deployment reflector disabled (403 Forbidden)");
                                    let mut guard = inner.write().await;
                                    if guard.generation == generation {
                                        guard.deployments_active = false;
                                        guard.deployments_forbidden = true;
                                    }
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-deployments", &ReflectorEvent::<DeploymentInfo>::Forbidden);
                                    break;
                                }
                                tracing::debug!("Deployment reflector error: {err}");
                            }
                        }
                    }
                }
            }
        });
    }

    fn spawn_node_reflector(
        &self,
        client: Client,
        generation: u64,
        token: CancellationToken,
        app: Option<AppHandle>,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let api: Api<Node> = Api::all(client);
            let mut stream = watcher(api, Config::default()).boxed();
            let mut init_buf: Option<HashMap<String, Node>> = None;
            let mut pending_batch: Vec<NodeInfo> = Vec::with_capacity(REFLECTOR_INIT_BATCH_SIZE);

            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    maybe_ev = stream.next() => {
                        let Some(ev) = maybe_ev else { break };
                        match ev {
                            Ok(WatchEvent::Init) => {
                                init_buf = Some(HashMap::new());
                                pending_batch.clear();
                            }
                            Ok(WatchEvent::InitApply(node)) => {
                                if let Some(buf) = init_buf.as_mut() {
                                    let key = object_key(&node);
                                    pending_batch.push(node_to_info(node.clone(), Default::default()));
                                    buf.insert(key, node);
                                    if pending_batch.len() >= REFLECTOR_INIT_BATCH_SIZE {
                                        let batch = std::mem::take(&mut pending_batch);
                                        emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::BatchAdded(batch));
                                    }
                                }
                            }
                            Ok(WatchEvent::InitDone) => {
                                if !pending_batch.is_empty() {
                                    let batch = std::mem::take(&mut pending_batch);
                                    emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::BatchAdded(batch));
                                }
                                if let Some(buf) = init_buf.take() {
                                    let valid_uids: Vec<String> = buf.keys().cloned().collect();
                                    let mut guard = inner.write().await;
                                    if guard.generation != generation { break; }
                                    guard.nodes = buf;
                                    guard.nodes_synced = true;
                                    let enriched = if guard.pods_synced {
                                        let pod_vec: Vec<Pod> = guard.pods.values().cloned().collect();
                                        let allocations = allocations_by_node(&pod_vec);
                                        Some(
                                            guard
                                                .nodes
                                                .values()
                                                .cloned()
                                                .map(|n| {
                                                    let name = n.metadata.name.as_deref().unwrap_or("");
                                                    let alloc = allocations.get(name).copied().unwrap_or_default();
                                                    node_to_info(n, alloc)
                                                })
                                                .collect::<Vec<_>>(),
                                        )
                                    } else {
                                        None
                                    };
                                    drop(guard);
                                    if let Some(items) = enriched {
                                        emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::BatchAdded(items));
                                    }
                                    emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::<NodeInfo>::Synced(valid_uids));
                                }
                            }
                            Ok(WatchEvent::Apply(node)) => {
                                let key = object_key(&node);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                let alloc = if guard.pods_synced {
                                    let pod_vec: Vec<Pod> = guard.pods.values().cloned().collect();
                                    let allocations = allocations_by_node(&pod_vec);
                                    let name = node.metadata.name.as_deref().unwrap_or("");
                                    allocations.get(name).copied().unwrap_or_default()
                                } else {
                                    Default::default()
                                };
                                let info = node_to_info(node.clone(), alloc);
                                let existed = guard.nodes.insert(key, node).is_some();
                                drop(guard);
                                let ev = if existed {
                                    ReflectorEvent::Modified(info)
                                } else {
                                    ReflectorEvent::Added(info)
                                };
                                emit_event(app.as_ref(), "reflector-nodes", &ev);
                            }
                            Ok(WatchEvent::Delete(node)) => {
                                let key = object_key(&node);
                                let info = node_to_info(node, Default::default());
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                guard.nodes.remove(&key);
                                drop(guard);
                                emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::Deleted(info));
                            }
                            Err(err) => {
                                if is_forbidden_watch_error(&err) {
                                    tracing::warn!("Node reflector disabled (403 Forbidden)");
                                    let mut guard = inner.write().await;
                                    if guard.generation == generation {
                                        guard.nodes_active = false;
                                        guard.nodes_forbidden = true;
                                    }
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-nodes", &ReflectorEvent::<NodeInfo>::Forbidden);
                                    break;
                                }
                                tracing::debug!("Node reflector error: {err}");
                            }
                        }
                    }
                }
            }
        });
    }

    fn spawn_event_reflector(
        &self,
        client: Client,
        generation: u64,
        token: CancellationToken,
        app: Option<AppHandle>,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let api: Api<Event> = Api::all(client);
            let mut stream = watcher(api, Config::default()).boxed();
            let mut init_buf: Option<HashMap<String, EventInfo>> = None;
            let mut pending_batch: Vec<EventInfo> = Vec::with_capacity(REFLECTOR_INIT_BATCH_SIZE);

            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    maybe_ev = stream.next() => {
                        let Some(ev) = maybe_ev else { break };
                        match ev {
                            Ok(WatchEvent::Init) => {
                                init_buf = Some(HashMap::new());
                                pending_batch.clear();
                            }
                            Ok(WatchEvent::InitApply(ev_obj)) => {
                                if let Some(buf) = init_buf.as_mut() {
                                    let key = object_key(&ev_obj);
                                    let info = event_to_info(ev_obj);
                                    pending_batch.push(info.clone());
                                    buf.insert(key, info);
                                    if pending_batch.len() >= REFLECTOR_INIT_BATCH_SIZE {
                                        let batch = std::mem::take(&mut pending_batch);
                                        emit_event(app.as_ref(), "reflector-events", &ReflectorEvent::BatchAdded(batch));
                                    }
                                }
                            }
                            Ok(WatchEvent::InitDone) => {
                                if !pending_batch.is_empty() {
                                    let batch = std::mem::take(&mut pending_batch);
                                    emit_event(app.as_ref(), "reflector-events", &ReflectorEvent::BatchAdded(batch));
                                }
                                if let Some(buf) = init_buf.take() {
                                    let valid_uids: Vec<String> = buf.keys().cloned().collect();
                                    let mut guard = inner.write().await;
                                    if guard.generation != generation { break; }
                                    guard.events = buf;
                                    guard.events_synced = true;
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-events", &ReflectorEvent::<EventInfo>::Synced(valid_uids));
                                }
                            }
                            Ok(WatchEvent::Apply(ev_obj)) => {
                                let key = object_key(&ev_obj);
                                let info = event_to_info(ev_obj);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                let existed = guard.events.insert(key, info.clone()).is_some();
                                drop(guard);
                                let ev = if existed {
                                    ReflectorEvent::Modified(info)
                                } else {
                                    ReflectorEvent::Added(info)
                                };
                                emit_event(app.as_ref(), "reflector-events", &ev);
                            }
                            Ok(WatchEvent::Delete(ev_obj)) => {
                                let key = object_key(&ev_obj);
                                let info = event_to_info(ev_obj);
                                let mut guard = inner.write().await;
                                if guard.generation != generation { break; }
                                guard.events.remove(&key);
                                drop(guard);
                                emit_event(app.as_ref(), "reflector-events", &ReflectorEvent::Deleted(info));
                            }
                            Err(err) => {
                                if is_forbidden_watch_error(&err) {
                                    tracing::warn!("Event reflector disabled (403 Forbidden)");
                                    let mut guard = inner.write().await;
                                    if guard.generation == generation {
                                        guard.events_active = false;
                                        guard.events_forbidden = true;
                                    }
                                    drop(guard);
                                    emit_event(app.as_ref(), "reflector-events", &ReflectorEvent::<EventInfo>::Forbidden);
                                    break;
                                }
                                tracing::debug!("Event reflector error: {err}");
                            }
                        }
                    }
                }
            }
        });
    }
}

impl Default for ResourceReflectorStore {
    fn default() -> Self {
        Self::new()
    }
}

#[command]
pub async fn get_reflector_status(
    reflector: State<'_, Arc<ResourceReflectorStore>>,
    resource: String,
) -> Result<ReflectorStatus, String> {
    Ok(reflector.get_status(&resource).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reflector_returns_none_before_initial_sync_and_clears_on_stop() {
        let store = ResourceReflectorStore::new();
        assert!(store.get_pods(None).await.is_none());
        assert!(store.get_deployments(None).await.is_none());
        assert!(store.get_nodes().await.is_none());
        assert!(store.get_events(None).await.is_none());
        assert_eq!(
            store.get_status("pods").await,
            ReflectorStatus {
                active: false,
                synced: false,
                forbidden: false
            }
        );

        {
            let mut guard = store.inner.write().await;
            guard.pods_active = true;
            guard.pods_synced = true;
            let mut p = Pod::default();
            p.metadata.name = Some("pod-a".to_string());
            p.metadata.namespace = Some("default".to_string());
            p.metadata.uid = Some("uid-1".to_string());
            guard.pods.insert("uid-1".to_string(), p);
        }

        assert_eq!(
            store.get_status("pods").await,
            ReflectorStatus {
                active: true,
                synced: true,
                forbidden: false
            }
        );
        let all = store.get_pods(None).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(store.get_pods(Some("kube-system")).await.unwrap().len(), 0);
        assert_eq!(store.get_pods(Some("default")).await.unwrap().len(), 1);

        store.stop().await;
        assert!(store.get_pods(None).await.is_none());
        assert_eq!(
            store.get_status("pods").await,
            ReflectorStatus {
                active: false,
                synced: false,
                forbidden: false
            }
        );
    }
}
