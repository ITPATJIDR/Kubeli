use crate::commands::resources::{
    allocations_by_node, deployment_to_info, event_to_info, node_to_info, DeploymentInfo,
    EventInfo, NodeInfo, PodInfo,
};
use crate::commands::watch::pod_to_info;
use futures::{Stream, StreamExt};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Event, Node, Pod};
use kube::api::Api;
use kube::runtime::watcher::{self, watcher, Config, Event as WatchEvent};
use kube::runtime::WatchStreamExt;
use kube::{Client, Resource, ResourceExt};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::HashMap;
use std::fmt::Debug;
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

/// One watched resource: its objects by key plus its watch status.
struct Slot<V> {
    map: HashMap<String, V>,
    active: bool,
    synced: bool,
    forbidden: bool,
}

impl<V> Default for Slot<V> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            active: false,
            synced: false,
            forbidden: false,
        }
    }
}

impl<V> Slot<V> {
    fn reset(&mut self, active: bool) {
        *self = Self {
            active,
            ..Self::default()
        };
    }

    fn status(&self) -> ReflectorStatus {
        ReflectorStatus {
            active: self.active,
            synced: self.synced,
            forbidden: self.forbidden,
        }
    }
}

#[derive(Default)]
struct ReflectorState {
    generation: u64,
    cancel: Option<CancellationToken>,
    pods: Slot<Pod>,
    deployments: Slot<DeploymentInfo>,
    nodes: Slot<Node>,
    events: Slot<EventInfo>,
}

impl ReflectorState {
    fn reset_all(&mut self, active: bool) {
        self.pods.reset(active);
        self.deployments.reset(active);
        self.nodes.reset(active);
        self.events.reset(active);
    }
}

/// How one resource type is watched, stored and sent to the frontend.
/// `K` is the watched object, `V` what the store keeps, `I` what the frontend gets.
struct Kind<K, V, I> {
    name: &'static str,
    slot: fn(&mut ReflectorState) -> &mut Slot<V>,
    store: fn(K) -> V,
    /// `None` when the full state is not at hand (initial list, deletes).
    to_info: fn(&V, Option<&ReflectorState>) -> I,
    /// Sent as one more batch after the initial sync, when rows depend on other slots.
    snapshot_on_sync: Option<fn(&ReflectorState) -> Vec<I>>,
}

static PODS: Kind<Pod, Pod, PodInfo> = Kind {
    name: "pods",
    slot: |s| &mut s.pods,
    store: |p| p,
    to_info: |p, _| pod_to_info(p.clone()),
    snapshot_on_sync: None,
};

static DEPLOYMENTS: Kind<Deployment, DeploymentInfo, DeploymentInfo> = Kind {
    name: "deployments",
    slot: |s| &mut s.deployments,
    store: deployment_to_info,
    to_info: |d, _| d.clone(),
    snapshot_on_sync: None,
};

static NODES: Kind<Node, Node, NodeInfo> = Kind {
    name: "nodes",
    slot: |s| &mut s.nodes,
    store: |n| n,
    to_info: node_info,
    // Initial node rows go out without pod allocations; resend them enriched.
    snapshot_on_sync: Some(nodes_snapshot),
};

static EVENTS: Kind<Event, EventInfo, EventInfo> = Kind {
    name: "events",
    slot: |s| &mut s.events,
    store: event_to_info,
    to_info: |e, _| e.clone(),
    snapshot_on_sync: None,
};

fn pod_allocations(
    state: &ReflectorState,
) -> HashMap<String, crate::commands::resources::NodeAllocation> {
    if !state.pods.synced {
        return HashMap::new();
    }
    let pods: Vec<Pod> = state.pods.map.values().cloned().collect();
    allocations_by_node(&pods)
}

fn node_info(node: &Node, state: Option<&ReflectorState>) -> NodeInfo {
    let name = node.metadata.name.as_deref().unwrap_or("");
    let alloc = state
        .and_then(|s| pod_allocations(s).get(name).copied())
        .unwrap_or_default();
    node_to_info(node.clone(), alloc)
}

fn nodes_snapshot(state: &ReflectorState) -> Vec<NodeInfo> {
    let allocations = pod_allocations(state);
    state
        .nodes
        .map
        .values()
        .map(|node| {
            let name = node.metadata.name.as_deref().unwrap_or("");
            let alloc = allocations.get(name).copied().unwrap_or_default();
            node_to_info(node.clone(), alloc)
        })
        .collect()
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

fn is_forbidden_watch_error(err: &watcher::Error) -> bool {
    matches!(
        err,
        watcher::Error::InitialListFailed(kube::Error::Api(api_err))
            | watcher::Error::WatchStartFailed(kube::Error::Api(api_err))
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

/// Applies watch events to the store and emits frontend events until the
/// stream ends, the token is cancelled, or the store moves to a newer generation.
async fn run_reflector<K, V, I, S, F>(
    kind: &Kind<K, V, I>,
    inner: Arc<RwLock<ReflectorState>>,
    generation: u64,
    token: CancellationToken,
    mut stream: S,
    emit: F,
) where
    K: Resource + Clone,
    S: Stream<Item = Result<WatchEvent<K>, watcher::Error>> + Unpin,
    F: Fn(ReflectorEvent<I>),
{
    let mut init_buf: Option<HashMap<String, V>> = None;
    let mut pending: Vec<I> = Vec::with_capacity(REFLECTOR_INIT_BATCH_SIZE);

    loop {
        let ev = tokio::select! {
            // Check cancel first so a stale cluster never emits after a switch.
            biased;
            _ = token.cancelled() => break,
            ev = stream.next() => match ev {
                Some(ev) => ev,
                None => break,
            },
        };

        match ev {
            Ok(WatchEvent::Init) => {
                init_buf = Some(HashMap::new());
                pending.clear();
            }
            Ok(WatchEvent::InitApply(obj)) => {
                let Some(buf) = init_buf.as_mut() else {
                    continue;
                };
                let key = object_key(&obj);
                let value = (kind.store)(obj);
                pending.push((kind.to_info)(&value, None));
                buf.insert(key, value);
                if pending.len() >= REFLECTOR_INIT_BATCH_SIZE {
                    if inner.read().await.generation != generation {
                        break;
                    }
                    emit(ReflectorEvent::BatchAdded(std::mem::take(&mut pending)));
                }
            }
            Ok(WatchEvent::InitDone) => {
                let Some(buf) = init_buf.take() else {
                    continue;
                };
                let valid_keys: Vec<String> = buf.keys().cloned().collect();
                let mut guard = inner.write().await;
                if guard.generation != generation {
                    break;
                }
                let slot = (kind.slot)(&mut guard);
                slot.map = buf;
                slot.synced = true;
                let snapshot = kind.snapshot_on_sync.map(|f| f(&guard));
                drop(guard);
                if !pending.is_empty() {
                    emit(ReflectorEvent::BatchAdded(std::mem::take(&mut pending)));
                }
                if let Some(items) = snapshot {
                    emit(ReflectorEvent::BatchAdded(items));
                }
                emit(ReflectorEvent::Synced(valid_keys));
            }
            Ok(WatchEvent::Apply(obj)) => {
                let key = object_key(&obj);
                let value = (kind.store)(obj);
                let mut guard = inner.write().await;
                if guard.generation != generation {
                    break;
                }
                let info = (kind.to_info)(&value, Some(&guard));
                let existed = (kind.slot)(&mut guard).map.insert(key, value).is_some();
                drop(guard);
                emit(if existed {
                    ReflectorEvent::Modified(info)
                } else {
                    ReflectorEvent::Added(info)
                });
            }
            Ok(WatchEvent::Delete(obj)) => {
                let key = object_key(&obj);
                let info = (kind.to_info)(&(kind.store)(obj), None);
                let mut guard = inner.write().await;
                if guard.generation != generation {
                    break;
                }
                (kind.slot)(&mut guard).map.remove(&key);
                drop(guard);
                emit(ReflectorEvent::Deleted(info));
            }
            Err(err) if is_forbidden_watch_error(&err) => {
                tracing::warn!("{} reflector disabled (403 Forbidden)", kind.name);
                let mut guard = inner.write().await;
                if guard.generation == generation {
                    let slot = (kind.slot)(&mut guard);
                    slot.active = false;
                    slot.forbidden = true;
                    drop(guard);
                    emit(ReflectorEvent::Forbidden);
                }
                break;
            }
            Err(err) => tracing::debug!("{} reflector error: {err}", kind.name),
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
        guard.reset_all(false);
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
            guard.reset_all(true);
            (guard.generation, token)
        };

        self.spawn(
            &PODS,
            client.clone(),
            generation,
            token.clone(),
            app.clone(),
        );
        self.spawn(
            &DEPLOYMENTS,
            client.clone(),
            generation,
            token.clone(),
            app.clone(),
        );
        self.spawn(
            &NODES,
            client.clone(),
            generation,
            token.clone(),
            app.clone(),
        );
        self.spawn(&EVENTS, client, generation, token, app);
    }

    fn spawn<K, V, I>(
        &self,
        kind: &'static Kind<K, V, I>,
        client: Client,
        generation: u64,
        token: CancellationToken,
        app: Option<AppHandle>,
    ) where
        K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug + Send + Sync + 'static,
        V: Send + Sync + 'static,
        I: Serialize + Clone + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let stream = watcher(Api::<K>::all(client), Config::default())
                .default_backoff()
                .boxed();
            let channel = format!("reflector-{}", kind.name);
            let emit = |ev: ReflectorEvent<I>| emit_event(app.as_ref(), &channel, &ev);
            run_reflector(kind, inner, generation, token, stream, emit).await;
        });
    }

    pub async fn get_status(&self, resource: &str) -> ReflectorStatus {
        let guard = self.inner.read().await;
        match resource {
            "pods" => guard.pods.status(),
            "deployments" => guard.deployments.status(),
            "nodes" => guard.nodes.status(),
            "events" => guard.events.status(),
            _ => Slot::<()>::default().status(),
        }
    }

    pub async fn get_pods(&self, namespace: Option<&str>) -> Option<Vec<PodInfo>> {
        let guard = self.inner.read().await;
        if !guard.pods.synced {
            return None;
        }
        let items = guard
            .pods
            .map
            .values()
            .filter(|p| namespace.is_none_or(|ns| p.metadata.namespace.as_deref() == Some(ns)))
            .cloned()
            .map(pod_to_info)
            .collect();
        Some(items)
    }

    pub async fn get_deployments(&self, namespace: Option<&str>) -> Option<Vec<DeploymentInfo>> {
        let guard = self.inner.read().await;
        if !guard.deployments.synced {
            return None;
        }
        let items = guard
            .deployments
            .map
            .values()
            .filter(|d| namespace.is_none_or(|ns| d.namespace == ns))
            .cloned()
            .collect();
        Some(items)
    }

    pub async fn get_nodes(&self) -> Option<Vec<NodeInfo>> {
        let guard = self.inner.read().await;
        guard.nodes.synced.then(|| nodes_snapshot(&guard))
    }

    pub async fn get_events(&self, namespace: Option<&str>) -> Option<Vec<EventInfo>> {
        let guard = self.inner.read().await;
        if !guard.events.synced {
            return None;
        }
        let items = guard
            .events
            .map
            .values()
            .filter(|e| namespace.is_none_or(|ns| e.namespace == ns))
            .cloned()
            .collect();
        Some(items)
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
    use std::sync::Mutex;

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
            guard.pods.active = true;
            guard.pods.synced = true;
            guard
                .pods
                .map
                .insert("uid-1".to_string(), pod("uid-1", "pod-a"));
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

    fn pod(uid: &str, name: &str) -> Pod {
        let mut p = Pod::default();
        p.metadata.name = Some(name.to_string());
        p.metadata.namespace = Some("default".to_string());
        p.metadata.uid = Some(uid.to_string());
        p
    }

    /// Runs the pod reflector over `events` against a store at `store_generation`
    /// (the task itself runs as generation 1) and returns what it emitted.
    async fn run_pods(
        store_generation: u64,
        events: Vec<Result<WatchEvent<Pod>, watcher::Error>>,
    ) -> (Arc<RwLock<ReflectorState>>, Vec<ReflectorEvent<PodInfo>>) {
        let inner = Arc::new(RwLock::new(ReflectorState::default()));
        {
            let mut guard = inner.write().await;
            guard.generation = store_generation;
            guard.reset_all(true);
        }
        let emitted = Mutex::new(Vec::new());
        run_reflector(
            &PODS,
            Arc::clone(&inner),
            1,
            CancellationToken::new(),
            futures::stream::iter(events),
            |ev| emitted.lock().unwrap().push(ev),
        )
        .await;
        (inner, emitted.into_inner().unwrap())
    }

    fn kinds(events: &[ReflectorEvent<PodInfo>]) -> Vec<&'static str> {
        events
            .iter()
            .map(|e| match e {
                ReflectorEvent::BatchAdded(_) => "BatchAdded",
                ReflectorEvent::Added(_) => "Added",
                ReflectorEvent::Modified(_) => "Modified",
                ReflectorEvent::Deleted(_) => "Deleted",
                ReflectorEvent::Synced(_) => "Synced",
                ReflectorEvent::Forbidden => "Forbidden",
            })
            .collect()
    }

    #[tokio::test]
    async fn initial_list_then_deltas_update_store_and_emit_in_order() {
        let (inner, emitted) = run_pods(
            1,
            vec![
                Ok(WatchEvent::Init),
                Ok(WatchEvent::InitApply(pod("a", "pod-a"))),
                Ok(WatchEvent::InitApply(pod("b", "pod-b"))),
                Ok(WatchEvent::InitDone),
                Ok(WatchEvent::Apply(pod("a", "pod-a"))),
                Ok(WatchEvent::Apply(pod("c", "pod-c"))),
                Ok(WatchEvent::Delete(pod("b", "pod-b"))),
            ],
        )
        .await;

        assert_eq!(
            kinds(&emitted),
            ["BatchAdded", "Synced", "Modified", "Added", "Deleted"]
        );
        let guard = inner.read().await;
        assert!(guard.pods.synced);
        let mut keys: Vec<_> = guard.pods.map.keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["a", "c"]);
    }

    // Regression guard: a task from the previous cluster must neither write
    // into the store nor emit anything once the store moved to a newer generation.
    #[tokio::test]
    async fn stale_generation_task_writes_and_emits_nothing() {
        let (inner, emitted) = run_pods(
            2,
            vec![
                Ok(WatchEvent::Init),
                Ok(WatchEvent::InitApply(pod("a", "pod-a"))),
                Ok(WatchEvent::InitDone),
                Ok(WatchEvent::Apply(pod("b", "pod-b"))),
            ],
        )
        .await;

        assert!(emitted.is_empty());
        let guard = inner.read().await;
        assert!(!guard.pods.synced);
        assert!(guard.pods.map.is_empty());
    }

    #[tokio::test]
    async fn forbidden_marks_slot_and_stops_the_reflector() {
        let forbidden = kube::Error::Api(Box::new(
            kube::core::Status::failure("forbidden", "Forbidden").with_code(403),
        ));
        let (inner, emitted) = run_pods(
            1,
            vec![
                Err(watcher::Error::InitialListFailed(forbidden)),
                Ok(WatchEvent::Apply(pod("a", "pod-a"))),
            ],
        )
        .await;

        assert_eq!(kinds(&emitted), ["Forbidden"]);
        let status = inner.read().await.pods.status();
        assert!(status.forbidden);
        assert!(!status.active);
        assert!(inner.read().await.pods.map.is_empty());
    }
}
