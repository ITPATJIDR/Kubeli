use crate::commands::resources::list_items_paginated;
use crate::k8s::AppState;
use chrono::{DateTime, SecondsFormat, Utc};
use k8s_openapi::api::core::v1::{ContainerStatus, Pod};
use kube::{
    api::{DeleteParams, DynamicObject, ListParams, Patch, PatchParams, PostParams},
    discovery::ApiResource,
    Api, Client,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use tauri::{command, State};

/// Argo Workflow execution phase.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ArgoWorkflowPhase {
    Pending,
    Running,
    Succeeded,
    Failed,
    Error,
    Unknown,
}

impl ArgoWorkflowPhase {
    pub fn from_status_str(s: &str) -> Self {
        match s {
            "Pending" => Self::Pending,
            "Running" => Self::Running,
            "Succeeded" => Self::Succeeded,
            "Failed" => Self::Failed,
            "Error" => Self::Error,
            _ => Self::Unknown,
        }
    }
}

/// Summary info for an Argo Workflow row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArgoWorkflowInfo {
    pub name: String,
    pub namespace: String,
    pub uid: String,
    pub phase: ArgoWorkflowPhase,
    pub progress: String,
    pub duration_secs: Option<i64>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub entrypoint: String,
    pub template_ref: Option<String>,
    pub message: Option<String>,
    pub suspended: bool,
    pub created_at: Option<String>,
}

/// Container runtime summary attached to a Pod node in the workflow graph.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArgoWorkflowContainerInfo {
    pub name: String,
    pub is_init: bool,
    pub state: String,
    pub reason: Option<String>,
    pub message: Option<String>,
    pub exit_code: Option<i32>,
}

/// Key/value parameter displayed on a workflow step node.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArgoWorkflowParam {
    pub name: String,
    pub value: String,
}

/// Node in an Argo Workflow execution DAG/Steps graph.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArgoWorkflowGraphNode {
    pub id: String,
    pub name: String,
    pub display_name: String,
    pub node_type: String,
    pub template_name: Option<String>,
    pub phase: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub duration_secs: Option<i64>,
    pub message: Option<String>,
    pub pod_name: Option<String>,
    pub pod_status_reason: Option<String>,
    pub containers: Vec<ArgoWorkflowContainerInfo>,
    pub host_node_name: Option<String>,
    pub boundary_id: Option<String>,
    pub children: Vec<String>,
    pub outbound_nodes: Vec<String>,
    pub inputs: Vec<ArgoWorkflowParam>,
    pub outputs: Vec<ArgoWorkflowParam>,
}

/// Directed edge between nodes in an Argo Workflow execution graph.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArgoWorkflowGraphEdge {
    pub id: String,
    pub source: String,
    pub target: String,
}

/// Full execution graph for an Argo Workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArgoWorkflowGraph {
    pub workflow_name: String,
    pub namespace: String,
    pub phase: ArgoWorkflowPhase,
    pub progress: String,
    pub duration_secs: Option<i64>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub message: Option<String>,
    pub nodes: Vec<ArgoWorkflowGraphNode>,
    pub edges: Vec<ArgoWorkflowGraphEdge>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ResolvedPodMeta {
    pub pod_name: String,
    pub status_reason: Option<String>,
    pub status_message: Option<String>,
    pub containers: Vec<ArgoWorkflowContainerInfo>,
}

pub(crate) fn workflow_api_resource() -> ApiResource {
    ApiResource {
        group: "argoproj.io".to_string(),
        version: "v1alpha1".to_string(),
        api_version: "argoproj.io/v1alpha1".to_string(),
        kind: "Workflow".to_string(),
        plural: "workflows".to_string(),
    }
}

fn workflow_template_api_resource() -> ApiResource {
    ApiResource {
        group: "argoproj.io".to_string(),
        version: "v1alpha1".to_string(),
        api_version: "argoproj.io/v1alpha1".to_string(),
        kind: "WorkflowTemplate".to_string(),
        plural: "workflowtemplates".to_string(),
    }
}

fn cluster_workflow_template_api_resource() -> ApiResource {
    ApiResource {
        group: "argoproj.io".to_string(),
        version: "v1alpha1".to_string(),
        api_version: "argoproj.io/v1alpha1".to_string(),
        kind: "ClusterWorkflowTemplate".to_string(),
        plural: "clusterworkflowtemplates".to_string(),
    }
}

/// Computes elapsed seconds between `started_at` and `finished_at` (or `now` if running).
pub(crate) fn compute_duration_secs(
    started_at: Option<&str>,
    finished_at: Option<&str>,
    now: DateTime<Utc>,
) -> Option<i64> {
    let start_str = started_at.filter(|s| !s.is_empty())?;
    let start = DateTime::parse_from_rfc3339(start_str)
        .ok()?
        .with_timezone(&Utc);
    let end = finished_at
        .filter(|s| !s.is_empty())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or(now);
    Some((end - start).num_seconds().max(0))
}

fn non_empty_str(val: &Value, key: &str) -> Option<String> {
    val.get(key)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

fn string_vec(val: &Value, key: &str) -> Vec<String> {
    val.get(key)
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

fn extract_params(node_val: &Value, section: &str) -> Vec<ArgoWorkflowParam> {
    node_val
        .get(section)
        .and_then(|s| s.get("parameters"))
        .and_then(|p| p.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let name = item.get("name")?.as_str()?.to_string();
                    let value = item
                        .get("value")
                        .map(|v| match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        })
                        .unwrap_or_default();
                    Some(ArgoWorkflowParam { name, value })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn extract_container_info(status: &ContainerStatus, is_init: bool) -> ArgoWorkflowContainerInfo {
    if let Some(state) = &status.state {
        if state.running.is_some() {
            return ArgoWorkflowContainerInfo {
                name: status.name.clone(),
                is_init,
                state: "Running".to_string(),
                reason: None,
                message: None,
                exit_code: None,
            };
        }
        if let Some(waiting) = &state.waiting {
            return ArgoWorkflowContainerInfo {
                name: status.name.clone(),
                is_init,
                state: "Waiting".to_string(),
                reason: waiting.reason.clone(),
                message: waiting.message.clone(),
                exit_code: None,
            };
        }
        if let Some(term) = &state.terminated {
            return ArgoWorkflowContainerInfo {
                name: status.name.clone(),
                is_init,
                state: if term.exit_code == 0 {
                    "Succeeded".to_string()
                } else {
                    "Failed".to_string()
                },
                reason: term.reason.clone(),
                message: term.message.clone(),
                exit_code: Some(term.exit_code),
            };
        }
    }

    ArgoWorkflowContainerInfo {
        name: status.name.clone(),
        is_init,
        state: if status.ready {
            "Ready".to_string()
        } else {
            "Pending".to_string()
        },
        reason: None,
        message: None,
        exit_code: None,
    }
}

pub(crate) fn extract_pod_meta(pod: &Pod) -> Option<(String, ResolvedPodMeta)> {
    let pod_name = pod.metadata.name.clone()?;
    let node_id = pod
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get("workflows.argoproj.io/node-id"))
        .cloned()
        .unwrap_or_else(|| pod_name.clone());

    let mut containers = Vec::new();
    let mut status_reason = None;
    let mut status_message = None;

    if let Some(status) = &pod.status {
        if let Some(init_statuses) = &status.init_container_statuses {
            for cs in init_statuses {
                let info = extract_container_info(cs, true);
                if status_reason.is_none()
                    && (info.state == "Waiting" || info.state == "Failed")
                    && info.reason.is_some()
                {
                    status_reason = info.reason.clone();
                    status_message = info.message.clone();
                }
                containers.push(info);
            }
        }
        if let Some(app_statuses) = &status.container_statuses {
            for cs in app_statuses {
                let info = extract_container_info(cs, false);
                if status_reason.is_none()
                    && (info.state == "Waiting" || info.state == "Failed")
                    && info.reason.is_some()
                {
                    status_reason = info.reason.clone();
                    status_message = info.message.clone();
                }
                containers.push(info);
            }
        }
        if status_reason.is_none() {
            if let Some(conds) = &status.conditions {
                for cond in conds {
                    if cond.status == "False" && cond.reason.as_deref() == Some("Unschedulable") {
                        status_reason = cond.reason.clone();
                        status_message = cond.message.clone();
                        break;
                    }
                }
            }
        }
        if status_reason.is_none() {
            status_reason = status.reason.clone();
        }
    }

    Some((
        node_id,
        ResolvedPodMeta {
            pod_name,
            status_reason,
            status_message,
            containers,
        },
    ))
}

#[cfg(test)]
pub(crate) fn parse_workflow_info(
    obj: &DynamicObject,
    now: DateTime<Utc>,
) -> Option<ArgoWorkflowInfo> {
    let name = obj.metadata.name.clone()?;
    let namespace = obj.metadata.namespace.clone().unwrap_or_default();
    let uid = obj.metadata.uid.clone().unwrap_or_default();
    let created_at = obj
        .metadata
        .creation_timestamp
        .as_ref()
        .map(|ts| ts.0.to_string());

    let spec = obj.data.get("spec");
    let entrypoint = spec
        .and_then(|s| s.get("entrypoint"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let template_ref = spec
        .and_then(|s| s.get("workflowTemplateRef"))
        .and_then(|r| r.get("name"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let suspended = spec
        .and_then(|s| s.get("suspend"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let status = obj.data.get("status");
    let phase = status
        .and_then(|s| s.get("phase"))
        .and_then(|v| v.as_str())
        .map(ArgoWorkflowPhase::from_status_str)
        .unwrap_or(ArgoWorkflowPhase::Pending);
    let progress = status
        .and_then(|s| s.get("progress"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let started_at = status.and_then(|s| non_empty_str(s, "startedAt"));
    let finished_at = status.and_then(|s| non_empty_str(s, "finishedAt"));
    let message = status.and_then(|s| non_empty_str(s, "message"));
    let duration_secs = compute_duration_secs(started_at.as_deref(), finished_at.as_deref(), now);

    Some(ArgoWorkflowInfo {
        name,
        namespace,
        uid,
        phase,
        progress,
        duration_secs,
        started_at,
        finished_at,
        entrypoint,
        template_ref,
        message,
        suspended,
        created_at,
    })
}

/// Catalog of Argo template definitions resolved from `spec.templates`,
/// `status.storedTemplates`, and fetched `(Cluster)WorkflowTemplate` objects.
#[derive(Debug, Clone, Default)]
pub(crate) struct TemplateCatalog {
    /// Local templates keyed by template name.
    pub local: HashMap<String, Value>,
    /// Namespaced templates keyed by `(workflow_template_name, template_name)`.
    pub namespaced: HashMap<(String, String), Value>,
    /// Cluster templates keyed by `(cluster_workflow_template_name, template_name)`.
    pub cluster: HashMap<(String, String), Value>,
    /// Default entrypoint if the workflow uses `workflowTemplateRef` without overriding `spec.entrypoint`.
    pub ref_entrypoint: Option<String>,
}

impl TemplateCatalog {
    pub fn from_workflow_and_refs(
        wf: &DynamicObject,
        external_ns_templates: &HashMap<String, Value>,
        external_cluster_templates: &HashMap<String, Value>,
    ) -> Self {
        let mut catalog = Self::default();

        if let Some(templates) = wf
            .data
            .get("spec")
            .and_then(|s| s.get("templates"))
            .and_then(|v| v.as_array())
        {
            for tpl in templates {
                if let Some(name) = tpl.get("name").and_then(|v| v.as_str()) {
                    catalog.local.insert(name.to_string(), tpl.clone());
                }
            }
        }

        if let Some(stored) = wf
            .data
            .get("status")
            .and_then(|s| s.get("storedTemplates"))
            .and_then(|v| v.as_object())
        {
            for (key, tpl) in stored {
                let parts: Vec<&str> = key.splitn(3, '/').collect();
                if parts.len() == 3 {
                    match parts[0] {
                        "namespaced" => {
                            catalog
                                .namespaced
                                .insert((parts[1].to_string(), parts[2].to_string()), tpl.clone());
                        }
                        "cluster" => {
                            catalog
                                .cluster
                                .insert((parts[1].to_string(), parts[2].to_string()), tpl.clone());
                        }
                        _ => {}
                    }
                }
            }
        }

        let root_ref_name = wf
            .data
            .get("spec")
            .and_then(|s| s.get("workflowTemplateRef"))
            .and_then(|r| r.get("name"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let root_ref_cluster = wf
            .data
            .get("spec")
            .and_then(|s| s.get("workflowTemplateRef"))
            .and_then(|r| r.get("clusterScope"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        for (wt_name, wt_val) in external_ns_templates {
            if Some(wt_name) == root_ref_name.as_ref() && !root_ref_cluster {
                if let Some(ep) = wt_val
                    .get("spec")
                    .and_then(|s| s.get("entrypoint"))
                    .and_then(|v| v.as_str())
                {
                    catalog.ref_entrypoint = Some(ep.to_string());
                }
            }
            if let Some(arr) = wt_val
                .get("spec")
                .and_then(|s| s.get("templates"))
                .and_then(|v| v.as_array())
            {
                for tpl in arr {
                    if let Some(tname) = tpl.get("name").and_then(|v| v.as_str()) {
                        catalog
                            .namespaced
                            .entry((wt_name.clone(), tname.to_string()))
                            .or_insert_with(|| tpl.clone());
                        if Some(wt_name) == root_ref_name.as_ref() && !root_ref_cluster {
                            catalog
                                .local
                                .entry(tname.to_string())
                                .or_insert_with(|| tpl.clone());
                        }
                    }
                }
            }
        }

        for (cwt_name, cwt_val) in external_cluster_templates {
            if Some(cwt_name) == root_ref_name.as_ref() && root_ref_cluster {
                if let Some(ep) = cwt_val
                    .get("spec")
                    .and_then(|s| s.get("entrypoint"))
                    .and_then(|v| v.as_str())
                {
                    catalog.ref_entrypoint = Some(ep.to_string());
                }
            }
            if let Some(arr) = cwt_val
                .get("spec")
                .and_then(|s| s.get("templates"))
                .and_then(|v| v.as_array())
            {
                for tpl in arr {
                    if let Some(tname) = tpl.get("name").and_then(|v| v.as_str()) {
                        catalog
                            .cluster
                            .entry((cwt_name.clone(), tname.to_string()))
                            .or_insert_with(|| tpl.clone());
                        if Some(cwt_name) == root_ref_name.as_ref() && root_ref_cluster {
                            catalog
                                .local
                                .entry(tname.to_string())
                                .or_insert_with(|| tpl.clone());
                        }
                    }
                }
            }
        }

        catalog
    }

    fn resolve_step_or_task(
        &self,
        item: &Value,
        current_scope: Option<(&str, bool)>,
    ) -> Option<(Value, Option<(String, bool)>)> {
        if let Some(inline_tpl) = item.get("inline") {
            return Some((inline_tpl.clone(), None));
        }

        if let Some(tref) = item.get("templateRef") {
            let ref_name = tref.get("name").and_then(|v| v.as_str())?;
            let tpl_name = tref.get("template").and_then(|v| v.as_str())?;
            let is_cluster = tref
                .get("clusterScope")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let tpl = if is_cluster {
                self.cluster
                    .get(&(ref_name.to_string(), tpl_name.to_string()))
                    .cloned()
            } else {
                self.namespaced
                    .get(&(ref_name.to_string(), tpl_name.to_string()))
                    .cloned()
            }?;
            return Some((tpl, Some((ref_name.to_string(), is_cluster))));
        }

        if let Some(tname) = item.get("template").and_then(|v| v.as_str()) {
            if let Some((scope_name, is_cluster)) = current_scope {
                let scoped = if is_cluster {
                    self.cluster
                        .get(&(scope_name.to_string(), tname.to_string()))
                } else {
                    self.namespaced
                        .get(&(scope_name.to_string(), tname.to_string()))
                };
                if let Some(tpl) = scoped {
                    return Some((tpl.clone(), Some((scope_name.to_string(), is_cluster))));
                }
            }
            if let Some(tpl) = self.local.get(tname) {
                return Some((tpl.clone(), None));
            }
        }

        None
    }
}

fn template_node_kind(tpl: &Value) -> &'static str {
    if tpl.get("dag").is_some() {
        "DAG"
    } else if tpl.get("steps").is_some() {
        "Steps"
    } else if tpl.get("suspend").is_some() {
        "Suspend"
    } else if tpl.get("http").is_some() {
        "HTTP"
    } else if tpl.get("plugin").is_some() {
        "Plugin"
    } else {
        "Pod"
    }
}

fn parse_dag_dependencies(task: &Value, sibling_names: &HashSet<String>) -> Vec<String> {
    let mut deps = Vec::new();
    let mut seen = HashSet::new();

    if let Some(arr) = task.get("dependencies").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(s) = item.as_str() {
                if seen.insert(s.to_string()) {
                    deps.push(s.to_string());
                }
            }
        }
    }

    if let Some(depends) = task.get("depends").and_then(|v| v.as_str()) {
        for token in
            depends.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | '&' | '|' | '!'))
        {
            if token.is_empty() {
                continue;
            }
            let base = token.split('.').next().unwrap_or("");
            if sibling_names.contains(base) && seen.insert(base.to_string()) {
                deps.push(base.to_string());
            }
        }
    }

    deps
}

const MAX_PLANNED_DEPTH: usize = 5;
const MAX_PLANNED_NODES: usize = 250;

struct PlannedGraphBuilder<'a> {
    catalog: &'a TemplateCatalog,
    nodes_by_id: HashMap<String, ArgoWorkflowGraphNode>,
    node_ids_by_name: HashMap<String, String>,
    edges: Vec<ArgoWorkflowGraphEdge>,
    edge_set: HashSet<(String, String)>,
    added_planned: usize,
}

impl<'a> PlannedGraphBuilder<'a> {
    fn add_edge(&mut self, source: &str, target: &str) {
        if source == target {
            return;
        }
        if self
            .edge_set
            .insert((source.to_string(), target.to_string()))
        {
            self.edges.push(ArgoWorkflowGraphEdge {
                id: format!("{}->{}", source, target),
                source: source.to_string(),
                target: target.to_string(),
            });
        }
    }

    fn find_existing_child(
        &self,
        expected_name: &str,
        parent_id: &str,
        short_label: &str,
    ) -> Option<String> {
        if let Some(id) = self.node_ids_by_name.get(expected_name) {
            return Some(id.clone());
        }
        for (id, node) in &self.nodes_by_id {
            if node.boundary_id.as_deref() == Some(parent_id)
                && (node.display_name == short_label
                    || node.display_name == format!("{}(0)", short_label))
            {
                return Some(id.clone());
            }
        }
        None
    }

    fn terminal_ids_for_node(&self, node_id: &str) -> Vec<String> {
        if let Some(node) = self.nodes_by_id.get(node_id) {
            if !node.outbound_nodes.is_empty() {
                return node.outbound_nodes.clone();
            }
            if node.node_type == "Retry" && !node.children.is_empty() {
                return node.children.clone();
            }
        }
        vec![node_id.to_string()]
    }

    fn ensure_planned_node(
        &mut self,
        node_name: &str,
        display_name: &str,
        node_type: &str,
        template_name: Option<String>,
        boundary_id: &str,
    ) -> Option<String> {
        if self.added_planned >= MAX_PLANNED_NODES {
            return None;
        }
        let id = format!("planned:{}", node_name);
        if self.nodes_by_id.contains_key(&id) {
            return Some(id);
        }
        self.added_planned += 1;
        self.nodes_by_id.insert(
            id.clone(),
            ArgoWorkflowGraphNode {
                id: id.clone(),
                name: node_name.to_string(),
                display_name: display_name.to_string(),
                node_type: node_type.to_string(),
                template_name,
                phase: "Planned".to_string(),
                started_at: None,
                finished_at: None,
                duration_secs: None,
                message: None,
                pod_name: None,
                pod_status_reason: None,
                containers: Vec::new(),
                host_node_name: None,
                boundary_id: Some(boundary_id.to_string()),
                children: Vec::new(),
                outbound_nodes: Vec::new(),
                inputs: Vec::new(),
                outputs: Vec::new(),
            },
        );
        self.node_ids_by_name
            .insert(node_name.to_string(), id.clone());
        Some(id)
    }

    /// Returns leaf/exit node IDs for a task/step so downstream dependencies connect cleanly.
    fn expand_template(
        &mut self,
        parent_id: &str,
        parent_name: &str,
        tpl: &Value,
        scope: Option<(&str, bool)>,
        depth: usize,
    ) -> Vec<String> {
        if depth > MAX_PLANNED_DEPTH {
            return vec![parent_id.to_string()];
        }

        if let Some(tasks) = tpl
            .get("dag")
            .and_then(|d| d.get("tasks"))
            .and_then(|t| t.as_array())
        {
            let sibling_names: HashSet<String> = tasks
                .iter()
                .filter_map(|t| {
                    t.get("name")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string())
                })
                .collect();

            let mut task_entries: HashMap<String, String> = HashMap::new();
            let mut task_exits: HashMap<String, Vec<String>> = HashMap::new();

            for task in tasks {
                let Some(tname) = task.get("name").and_then(|v| v.as_str()) else {
                    continue;
                };
                let full_name = format!("{}.{}", parent_name, tname);
                let resolved = self.catalog.resolve_step_or_task(task, scope);
                let child_tpl_name = task
                    .get("template")
                    .and_then(|v| v.as_str())
                    .or_else(|| {
                        task.get("templateRef")
                            .and_then(|r| r.get("template"))
                            .and_then(|v| v.as_str())
                    })
                    .map(|s| s.to_string());

                let (node_id, existed) = if let Some(existing_id) =
                    self.find_existing_child(&full_name, parent_id, tname)
                {
                    (existing_id, true)
                } else {
                    let node_type = resolved
                        .as_ref()
                        .map(|(t, _)| template_node_kind(t))
                        .unwrap_or("Pod");
                    let Some(pid) = self.ensure_planned_node(
                        &full_name,
                        tname,
                        node_type,
                        child_tpl_name,
                        parent_id,
                    ) else {
                        continue;
                    };
                    (pid, false)
                };

                task_entries.insert(tname.to_string(), node_id.clone());

                let exits = if let Some((ref child_tpl, ref next_scope)) = resolved {
                    let kind = template_node_kind(child_tpl);
                    if kind == "DAG" || kind == "Steps" {
                        let next_scope_ref = next_scope.as_ref().map(|(s, c)| (s.as_str(), *c));
                        let inner_exits = self.expand_template(
                            &node_id,
                            &full_name,
                            child_tpl,
                            next_scope_ref,
                            depth + 1,
                        );
                        if existed {
                            self.terminal_ids_for_node(&node_id)
                        } else {
                            inner_exits
                        }
                    } else if existed {
                        self.terminal_ids_for_node(&node_id)
                    } else {
                        vec![node_id.clone()]
                    }
                } else if existed {
                    self.terminal_ids_for_node(&node_id)
                } else {
                    vec![node_id.clone()]
                };

                task_exits.insert(tname.to_string(), exits);
            }

            let mut depended_by_any = HashSet::new();
            for task in tasks {
                let Some(tname) = task.get("name").and_then(|v| v.as_str()) else {
                    continue;
                };
                let Some(target_id) = task_entries.get(tname).cloned() else {
                    continue;
                };
                let deps = parse_dag_dependencies(task, &sibling_names);
                if deps.is_empty() {
                    if !self
                        .nodes_by_id
                        .get(parent_id)
                        .map(|p| p.children.contains(&target_id))
                        .unwrap_or(false)
                    {
                        self.add_edge(parent_id, &target_id);
                    }
                } else {
                    for dep in deps {
                        depended_by_any.insert(dep.clone());
                        if let Some(prev_exits) = task_exits.get(&dep) {
                            for prev_id in prev_exits {
                                let already_linked = self
                                    .nodes_by_id
                                    .get(prev_id)
                                    .map(|n| n.children.contains(&target_id))
                                    .unwrap_or(false);
                                if !already_linked {
                                    self.add_edge(prev_id, &target_id);
                                }
                            }
                        } else if let Some(prev_entry) = task_entries.get(&dep) {
                            self.add_edge(prev_entry, &target_id);
                        }
                    }
                }
            }

            let leaf_exits: Vec<String> = sibling_names
                .iter()
                .filter(|n| !depended_by_any.contains(*n))
                .flat_map(|n| task_exits.get(n).cloned().unwrap_or_default())
                .collect();
            return if leaf_exits.is_empty() {
                vec![parent_id.to_string()]
            } else {
                leaf_exits
            };
        }

        if let Some(stages) = tpl.get("steps").and_then(|s| s.as_array()) {
            let mut prev_stage_exits: Vec<String> = vec![parent_id.to_string()];

            for (stage_idx, stage) in stages.iter().enumerate() {
                let Some(parallel_steps) = stage.as_array() else {
                    continue;
                };
                let mut current_stage_exits = Vec::new();
                let group_name = format!("{}[{}]", parent_name, stage_idx);

                for step in parallel_steps {
                    let Some(sname) = step.get("name").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let full_name = format!("{}.{}", group_name, sname);
                    let resolved = self.catalog.resolve_step_or_task(step, scope);
                    let child_tpl_name = step
                        .get("template")
                        .and_then(|v| v.as_str())
                        .or_else(|| {
                            step.get("templateRef")
                                .and_then(|r| r.get("template"))
                                .and_then(|v| v.as_str())
                        })
                        .map(|s| s.to_string());

                    let step_group_parent = self
                        .node_ids_by_name
                        .get(&group_name)
                        .cloned()
                        .unwrap_or_else(|| parent_id.to_string());

                    let (node_id, existed) = if let Some(existing_id) =
                        self.find_existing_child(&full_name, &step_group_parent, sname)
                    {
                        (existing_id, true)
                    } else {
                        let node_type = resolved
                            .as_ref()
                            .map(|(t, _)| template_node_kind(t))
                            .unwrap_or("Pod");
                        let Some(pid) = self.ensure_planned_node(
                            &full_name,
                            sname,
                            node_type,
                            child_tpl_name,
                            parent_id,
                        ) else {
                            continue;
                        };
                        (pid, false)
                    };

                    if !existed {
                        for prev_id in &prev_stage_exits {
                            self.add_edge(prev_id, &node_id);
                        }
                    }

                    if let Some((ref child_tpl, ref next_scope)) = resolved {
                        let kind = template_node_kind(child_tpl);
                        if kind == "DAG" || kind == "Steps" {
                            let next_scope_ref = next_scope.as_ref().map(|(s, c)| (s.as_str(), *c));
                            let inner_exits = self.expand_template(
                                &node_id,
                                &full_name,
                                child_tpl,
                                next_scope_ref,
                                depth + 1,
                            );
                            if existed {
                                current_stage_exits.extend(self.terminal_ids_for_node(&node_id));
                            } else {
                                current_stage_exits.extend(inner_exits);
                            }
                            continue;
                        }
                    }
                    if existed {
                        current_stage_exits.extend(self.terminal_ids_for_node(&node_id));
                    } else {
                        current_stage_exits.push(node_id);
                    }
                }

                if !current_stage_exits.is_empty() {
                    prev_stage_exits = current_stage_exits;
                }
            }

            return prev_stage_exits;
        }

        vec![parent_id.to_string()]
    }
}

pub(crate) fn parse_workflow_graph_with_catalog(
    obj: &DynamicObject,
    pod_map: &HashMap<String, ResolvedPodMeta>,
    catalog: &TemplateCatalog,
    now: DateTime<Utc>,
) -> ArgoWorkflowGraph {
    let workflow_name = obj.metadata.name.clone().unwrap_or_default();
    let namespace = obj.metadata.namespace.clone().unwrap_or_default();
    let status = obj.data.get("status");

    let phase = status
        .and_then(|s| s.get("phase"))
        .and_then(|v| v.as_str())
        .map(ArgoWorkflowPhase::from_status_str)
        .unwrap_or(ArgoWorkflowPhase::Pending);
    let progress = status
        .and_then(|s| s.get("progress"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let started_at = status.and_then(|s| non_empty_str(s, "startedAt"));
    let finished_at = status.and_then(|s| non_empty_str(s, "finishedAt"));
    let message = status.and_then(|s| non_empty_str(s, "message"));
    let duration_secs = compute_duration_secs(started_at.as_deref(), finished_at.as_deref(), now);

    let mut nodes_by_id = HashMap::new();
    let mut node_ids_by_name = HashMap::new();

    if let Some(nodes_map) = status
        .and_then(|s| s.get("nodes"))
        .and_then(|v| v.as_object())
    {
        for (key, node_val) in nodes_map {
            let id = non_empty_str(node_val, "id").unwrap_or_else(|| key.clone());
            let name = non_empty_str(node_val, "name").unwrap_or_else(|| id.clone());
            let display_name =
                non_empty_str(node_val, "displayName").unwrap_or_else(|| name.clone());
            let node_type = non_empty_str(node_val, "type").unwrap_or_else(|| "Pod".to_string());
            let template_name = non_empty_str(node_val, "templateName");
            let node_phase =
                non_empty_str(node_val, "phase").unwrap_or_else(|| "Pending".to_string());
            let node_started = non_empty_str(node_val, "startedAt");
            let node_finished = non_empty_str(node_val, "finishedAt");
            let node_duration =
                compute_duration_secs(node_started.as_deref(), node_finished.as_deref(), now);
            let mut node_message = non_empty_str(node_val, "message");
            let host_node_name = non_empty_str(node_val, "hostNodeName");
            let boundary_id = non_empty_str(node_val, "boundaryID");
            let children = string_vec(node_val, "children");
            let outbound_nodes = string_vec(node_val, "outboundNodes");
            let inputs = extract_params(node_val, "inputs");
            let outputs = extract_params(node_val, "outputs");

            let (pod_name, pod_status_reason, containers) = if node_type == "Pod" {
                if let Some(pod_meta) = pod_map.get(&id) {
                    if node_message.is_none() {
                        node_message = pod_meta.status_message.clone();
                    }
                    (
                        Some(pod_meta.pod_name.clone()),
                        pod_meta.status_reason.clone(),
                        pod_meta.containers.clone(),
                    )
                } else {
                    (None, None, Vec::new())
                }
            } else {
                (None, None, Vec::new())
            };

            node_ids_by_name.insert(name.clone(), id.clone());
            nodes_by_id.insert(
                id.clone(),
                ArgoWorkflowGraphNode {
                    id,
                    name,
                    display_name,
                    node_type,
                    template_name,
                    phase: node_phase,
                    started_at: node_started,
                    finished_at: node_finished,
                    duration_secs: node_duration,
                    message: node_message,
                    pod_name,
                    pod_status_reason,
                    containers,
                    host_node_name,
                    boundary_id,
                    children,
                    outbound_nodes,
                    inputs,
                    outputs,
                },
            );
        }
    }

    let mut edges = Vec::new();
    let mut edge_set = HashSet::new();
    for node in nodes_by_id.values() {
        for child in &node.children {
            if nodes_by_id.contains_key(child) && edge_set.insert((node.id.clone(), child.clone()))
            {
                edges.push(ArgoWorkflowGraphEdge {
                    id: format!("{}->{}", node.id, child),
                    source: node.id.clone(),
                    target: child.clone(),
                });
            }
        }
    }

    let spec_entrypoint = obj
        .data
        .get("spec")
        .and_then(|s| s.get("entrypoint"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| catalog.ref_entrypoint.clone());

    if let Some(ep_name) = spec_entrypoint {
        if let Some(ep_tpl) = catalog.local.get(&ep_name) {
            let root_kind = template_node_kind(ep_tpl);
            if root_kind == "DAG" || root_kind == "Steps" {
                let root_ref_scope = obj
                    .data
                    .get("spec")
                    .and_then(|s| s.get("workflowTemplateRef"))
                    .and_then(|r| {
                        let name = r.get("name")?.as_str()?;
                        let cluster = r
                            .get("clusterScope")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        Some((name, cluster))
                    });

                if !nodes_by_id.contains_key(&workflow_name) && !workflow_name.is_empty() {
                    nodes_by_id.insert(
                        workflow_name.clone(),
                        ArgoWorkflowGraphNode {
                            id: workflow_name.clone(),
                            name: workflow_name.clone(),
                            display_name: workflow_name.clone(),
                            node_type: root_kind.to_string(),
                            template_name: Some(ep_name.clone()),
                            phase: status
                                .and_then(|s| non_empty_str(s, "phase"))
                                .unwrap_or_else(|| "Pending".to_string()),
                            started_at: started_at.clone(),
                            finished_at: finished_at.clone(),
                            duration_secs,
                            message: message.clone(),
                            pod_name: None,
                            pod_status_reason: None,
                            containers: Vec::new(),
                            host_node_name: None,
                            boundary_id: None,
                            children: Vec::new(),
                            outbound_nodes: Vec::new(),
                            inputs: Vec::new(),
                            outputs: Vec::new(),
                        },
                    );
                }

                if !workflow_name.is_empty() {
                    let mut builder = PlannedGraphBuilder {
                        catalog,
                        nodes_by_id,
                        node_ids_by_name,
                        edges,
                        edge_set,
                        added_planned: 0,
                    };
                    builder.expand_template(
                        &workflow_name,
                        &workflow_name,
                        ep_tpl,
                        root_ref_scope,
                        0,
                    );
                    nodes_by_id = builder.nodes_by_id;
                    edges = builder.edges;
                }
            }
        }
    }

    let mut nodes: Vec<ArgoWorkflowGraphNode> = nodes_by_id.into_values().collect();
    nodes.sort_by(|a, b| {
        let a_root = a.id == workflow_name;
        let b_root = b.id == workflow_name;
        b_root
            .cmp(&a_root)
            .then_with(|| a.started_at.cmp(&b.started_at))
            .then_with(|| a.name.cmp(&b.name))
    });

    ArgoWorkflowGraph {
        workflow_name,
        namespace,
        phase,
        progress,
        duration_secs,
        started_at,
        finished_at,
        message,
        nodes,
        edges,
    }
}

fn collect_template_refs(wf: &DynamicObject) -> (HashSet<String>, HashSet<String>) {
    let mut ns_refs = HashSet::new();
    let mut cluster_refs = HashSet::new();

    if let Some(wt) = wf
        .data
        .get("spec")
        .and_then(|s| s.get("workflowTemplateRef"))
    {
        if let Some(name) = wt.get("name").and_then(|v| v.as_str()) {
            if wt
                .get("clusterScope")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                cluster_refs.insert(name.to_string());
            } else {
                ns_refs.insert(name.to_string());
            }
        }
    }

    if let Some(templates) = wf
        .data
        .get("spec")
        .and_then(|s| s.get("templates"))
        .and_then(|v| v.as_array())
    {
        for tpl in templates {
            if let Some(tasks) = tpl
                .get("dag")
                .and_then(|d| d.get("tasks"))
                .and_then(|v| v.as_array())
            {
                for task in tasks {
                    if let Some(tref) = task.get("templateRef") {
                        if let Some(name) = tref.get("name").and_then(|v| v.as_str()) {
                            if tref
                                .get("clusterScope")
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false)
                            {
                                cluster_refs.insert(name.to_string());
                            } else {
                                ns_refs.insert(name.to_string());
                            }
                        }
                    }
                }
            }
            if let Some(stages) = tpl.get("steps").and_then(|v| v.as_array()) {
                for stage in stages {
                    if let Some(steps) = stage.as_array() {
                        for step in steps {
                            if let Some(tref) = step.get("templateRef") {
                                if let Some(name) = tref.get("name").and_then(|v| v.as_str()) {
                                    if tref
                                        .get("clusterScope")
                                        .and_then(|v| v.as_bool())
                                        .unwrap_or(false)
                                    {
                                        cluster_refs.insert(name.to_string());
                                    } else {
                                        ns_refs.insert(name.to_string());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    (ns_refs, cluster_refs)
}

async fn fetch_external_templates(
    client: &Client,
    namespace: &str,
    wf: &DynamicObject,
) -> (HashMap<String, Value>, HashMap<String, Value>) {
    let (ns_refs, cluster_refs) = collect_template_refs(wf);
    let mut ns_map = HashMap::new();
    let mut cluster_map = HashMap::new();

    if !ns_refs.is_empty() {
        let wt_ar = workflow_template_api_resource();
        let wt_api: Api<DynamicObject> = Api::namespaced_with(client.clone(), namespace, &wt_ar);
        for name in ns_refs {
            if let Ok(obj) = wt_api.get(&name).await {
                if let Ok(val) = serde_json::to_value(&obj) {
                    ns_map.insert(name, val);
                }
            }
        }
    }

    if !cluster_refs.is_empty() {
        let cwt_ar = cluster_workflow_template_api_resource();
        let cwt_api: Api<DynamicObject> = Api::all_with(client.clone(), &cwt_ar);
        for name in cluster_refs {
            if let Ok(obj) = cwt_api.get(&name).await {
                if let Ok(val) = serde_json::to_value(&obj) {
                    cluster_map.insert(name, val);
                }
            }
        }
    }

    (ns_map, cluster_map)
}

fn is_leaf_executable_type(node_type: &str) -> bool {
    matches!(
        node_type,
        "Pod" | "Skipped" | "HTTP" | "Plugin" | "Container" | "Suspend"
    )
}

/// Mutates a Workflow JSON document in-place to retry failed/error nodes
/// following Argo Workflows' `FormulateRetryWorkflow` conventions.
/// Returns the IDs of the failed nodes it reset; their pods must be deleted
/// before the update, or the controller reuses them and fails the node again.
pub(crate) fn formulate_retry_workflow(val: &mut Value) -> Result<HashSet<String>, String> {
    let phase = val
        .get("status")
        .and_then(|s| s.get("phase"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if phase != "Failed" && phase != "Error" {
        return Err(format!(
            "Workflow must be in Failed or Error phase to retry (current: {})",
            if phase.is_empty() { "Unknown" } else { phase }
        ));
    }

    if let Some(spec) = val.get_mut("spec").and_then(|v| v.as_object_mut()) {
        spec.remove("shutdown");
        spec.remove("suspend");
    }

    if let Some(labels) = val
        .get_mut("metadata")
        .and_then(|m| m.get_mut("labels"))
        .and_then(|l| l.as_object_mut())
    {
        labels.remove("workflows.argoproj.io/completed");
        labels.remove("workflows.argoproj.io/phase");
    }

    let mut removed = HashSet::new();
    if let Some(status) = val.get_mut("status").and_then(|s| s.as_object_mut()) {
        status.insert("phase".to_string(), json!("Running"));
        status.remove("finishedAt");
        status.remove("message");

        if let Some(nodes_map) = status.get_mut("nodes").and_then(|n| n.as_object_mut()) {
            let to_delete: HashSet<String> = nodes_map
                .iter()
                .filter_map(|(id, node)| {
                    let node_phase = node.get("phase").and_then(|v| v.as_str()).unwrap_or("");
                    let node_type = node.get("type").and_then(|v| v.as_str()).unwrap_or("");
                    let has_children = node
                        .get("children")
                        .and_then(|v| v.as_array())
                        .map(|a| !a.is_empty())
                        .unwrap_or(false);
                    if (node_phase == "Failed" || node_phase == "Error")
                        && (is_leaf_executable_type(node_type) || !has_children)
                    {
                        Some(id.clone())
                    } else {
                        None
                    }
                })
                .collect();

            for id in &to_delete {
                nodes_map.remove(id);
            }
            removed = to_delete.clone();

            for node in nodes_map.values_mut() {
                if let Some(node_obj) = node.as_object_mut() {
                    for list_key in ["children", "outboundNodes"] {
                        if let Some(arr) = node_obj.get_mut(list_key).and_then(|v| v.as_array_mut())
                        {
                            arr.retain(|item| {
                                item.as_str()
                                    .map(|s| !to_delete.contains(s))
                                    .unwrap_or(true)
                            });
                        }
                    }

                    let node_phase = node_obj.get("phase").and_then(|v| v.as_str()).unwrap_or("");
                    if node_phase == "Failed" || node_phase == "Error" {
                        node_obj.insert("phase".to_string(), json!("Running"));
                        node_obj.remove("finishedAt");
                        node_obj.remove("message");
                    }
                }
            }
        }
    }

    Ok(removed)
}

/// Builds a fresh Workflow manifest from an existing Workflow so the Argo
/// controller creates and schedules a new run via `metadata.generateName`.
pub(crate) fn formulate_resubmit_workflow(original: &Value) -> Value {
    let meta = original.get("metadata");
    let orig_name = meta
        .and_then(|m| m.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("workflow");
    let namespace = meta
        .and_then(|m| m.get("namespace"))
        .and_then(|v| v.as_str())
        .unwrap_or("default");
    let generate_name = meta
        .and_then(|m| m.get("generateName"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("{}-", orig_name));

    let mut labels = serde_json::Map::new();
    if let Some(orig_labels) = meta
        .and_then(|m| m.get("labels"))
        .and_then(|l| l.as_object())
    {
        for (k, v) in orig_labels {
            if k != "workflows.argoproj.io/completed" && k != "workflows.argoproj.io/phase" {
                labels.insert(k.clone(), v.clone());
            }
        }
    }

    let mut annotations = serde_json::Map::new();
    if let Some(orig_annotations) = meta
        .and_then(|m| m.get("annotations"))
        .and_then(|a| a.as_object())
    {
        for (k, v) in orig_annotations {
            if k != "kubectl.kubernetes.io/last-applied-configuration"
                && !k.starts_with("workflows.argoproj.io/")
            {
                annotations.insert(k.clone(), v.clone());
            }
        }
    }

    let mut spec = original.get("spec").cloned().unwrap_or_else(|| json!({}));
    if let Some(spec_obj) = spec.as_object_mut() {
        spec_obj.remove("shutdown");
        spec_obj.remove("suspend");
    }

    let mut new_meta = json!({
        "namespace": namespace,
        "generateName": generate_name,
    });
    if !labels.is_empty() {
        new_meta["labels"] = Value::Object(labels);
    }
    if !annotations.is_empty() {
        new_meta["annotations"] = Value::Object(annotations);
    }

    json!({
        "apiVersion": "argoproj.io/v1alpha1",
        "kind": "Workflow",
        "metadata": new_meta,
        "spec": spec,
    })
}

/// Clears `spec.suspend` and completes any running `Suspend` steps in-place.
pub(crate) fn formulate_resume_workflow(val: &mut Value, finished_at_iso: &str) -> bool {
    let mut changed = false;

    if let Some(spec) = val.get_mut("spec").and_then(|v| v.as_object_mut()) {
        if spec.get("suspend").and_then(|v| v.as_bool()) == Some(true) {
            spec.remove("suspend");
            changed = true;
        }
    }

    if let Some(nodes_map) = val
        .get_mut("status")
        .and_then(|s| s.get_mut("nodes"))
        .and_then(|n| n.as_object_mut())
    {
        for node in nodes_map.values_mut() {
            if let Some(node_obj) = node.as_object_mut() {
                let is_suspend = node_obj.get("type").and_then(|v| v.as_str()) == Some("Suspend");
                let is_running = node_obj.get("phase").and_then(|v| v.as_str()) == Some("Running");
                if is_suspend && is_running {
                    node_obj.insert("phase".to_string(), json!("Succeeded"));
                    node_obj.insert("finishedAt".to_string(), json!(finished_at_iso));
                    changed = true;
                }
            }
        }
    }

    changed
}

/// Minimal Workflow projection used when listing workflows so `status.nodes`,
/// `status.storedTemplates`, and `spec.templates` are skipped during JSON streaming.
#[derive(Debug, Clone, Deserialize)]
struct MinimalWorkflow {
    metadata: kube::api::ObjectMeta,
    #[serde(default)]
    spec: Option<MinimalWorkflowSpec>,
    #[serde(default)]
    status: Option<MinimalWorkflowStatus>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct MinimalWorkflowSpec {
    #[serde(default)]
    entrypoint: Option<String>,
    #[serde(default, rename = "workflowTemplateRef")]
    workflow_template_ref: Option<MinimalTemplateRef>,
    #[serde(default)]
    suspend: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct MinimalTemplateRef {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct MinimalWorkflowStatus {
    #[serde(default)]
    phase: Option<String>,
    #[serde(default)]
    progress: Option<String>,
    #[serde(default, rename = "startedAt")]
    started_at: Option<String>,
    #[serde(default, rename = "finishedAt")]
    finished_at: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

impl kube::Resource for MinimalWorkflow {
    type DynamicType = ApiResource;
    type Scope = kube::core::DynamicResourceScope;

    fn kind(dt: &ApiResource) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(&dt.kind)
    }

    fn group(dt: &ApiResource) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(&dt.group)
    }

    fn version(dt: &ApiResource) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(&dt.version)
    }

    fn plural(dt: &ApiResource) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(&dt.plural)
    }

    fn api_version(dt: &ApiResource) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(&dt.api_version)
    }

    fn meta(&self) -> &kube::api::ObjectMeta {
        &self.metadata
    }

    fn meta_mut(&mut self) -> &mut kube::api::ObjectMeta {
        &mut self.metadata
    }
}

fn minimal_workflow_to_info(wf: MinimalWorkflow, now: DateTime<Utc>) -> Option<ArgoWorkflowInfo> {
    let name = wf.metadata.name?;
    let namespace = wf.metadata.namespace.unwrap_or_default();
    let uid = wf.metadata.uid.unwrap_or_default();
    let created_at = wf.metadata.creation_timestamp.map(|ts| ts.0.to_string());

    let spec = wf.spec.unwrap_or_default();
    let entrypoint = spec.entrypoint.unwrap_or_default();
    let template_ref = spec
        .workflow_template_ref
        .and_then(|r| r.name)
        .filter(|s| !s.is_empty());
    let suspended = spec.suspend.unwrap_or(false);

    let status = wf.status.unwrap_or_default();
    let phase = status
        .phase
        .as_deref()
        .map(ArgoWorkflowPhase::from_status_str)
        .unwrap_or(ArgoWorkflowPhase::Pending);
    let progress = status.progress.unwrap_or_default();
    let started_at = status.started_at.filter(|s| !s.is_empty());
    let finished_at = status.finished_at.filter(|s| !s.is_empty());
    let message = status.message.filter(|s| !s.is_empty());
    let duration_secs = compute_duration_secs(started_at.as_deref(), finished_at.as_deref(), now);

    Some(ArgoWorkflowInfo {
        name,
        namespace,
        uid,
        phase,
        progress,
        duration_secs,
        started_at,
        finished_at,
        entrypoint,
        template_ref,
        message,
        suspended,
        created_at,
    })
}

/// List all Argo Workflows in the cluster or a specific namespace.
#[command]
pub async fn list_argo_workflows(
    state: State<'_, AppState>,
    namespace: Option<String>,
) -> Result<Vec<ArgoWorkflowInfo>, String> {
    let client = match state.k8s.get_client().await {
        Ok(c) => c,
        Err(_) => return Ok(Vec::new()),
    };

    let ar = workflow_api_resource();
    let lp = ListParams::default();

    let result = if let Some(ref ns) = namespace {
        let api: Api<MinimalWorkflow> = Api::namespaced_with(client.clone(), ns, &ar);
        list_items_paginated(&api, &lp).await
    } else {
        let api: Api<MinimalWorkflow> = Api::all_with(client.clone(), &ar);
        list_items_paginated(&api, &lp).await
    };

    let items = match result {
        Ok(items) => items,
        Err(kube::Error::Api(err)) if err.code == 404 => return Ok(Vec::new()),
        Err(e) => return Err(format!("Failed to list Argo Workflows: {}", e)),
    };

    let now = Utc::now();
    let workflows = items
        .into_iter()
        .filter_map(|wf| minimal_workflow_to_info(wf, now))
        .collect();

    Ok(workflows)
}

/// Fetch full execution DAG/Steps graph for a single Argo Workflow,
/// resolving live pod names/container states and expanding planned template steps.
#[command]
pub async fn get_argo_workflow_graph(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<ArgoWorkflowGraph, String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client.clone(), &namespace, &ar);

    let wf = api
        .get(&name)
        .await
        .map_err(|e| format!("Failed to get Argo Workflow: {}", e))?;

    let pod_api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let pod_lp = ListParams::default().labels(&format!("workflows.argoproj.io/workflow={}", name));
    let mut pod_map = HashMap::new();
    if let Ok(pods) = list_items_paginated(&pod_api, &pod_lp).await {
        for pod in pods {
            if let Some((node_id, meta)) = extract_pod_meta(&pod) {
                pod_map.insert(node_id, meta);
            }
        }
    }

    let (external_ns, external_cluster) = fetch_external_templates(&client, &namespace, &wf).await;
    let catalog = TemplateCatalog::from_workflow_and_refs(&wf, &external_ns, &external_cluster);

    Ok(parse_workflow_graph_with_catalog(
        &wf,
        &pod_map,
        &catalog,
        Utc::now(),
    ))
}

/// Retry a Failed or Error Argo Workflow in place.
#[command]
pub async fn retry_argo_workflow(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<(), String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client.clone(), &namespace, &ar);

    let obj = api
        .get(&name)
        .await
        .map_err(|e| format!("Failed to get Argo Workflow: {}", e))?;
    let mut val = serde_json::to_value(&obj).map_err(|e| e.to_string())?;
    let reset_nodes = formulate_retry_workflow(&mut val)?;

    // Same order as Argo's own retry: delete the failed pods, then update the workflow.
    let pod_api: Api<Pod> = Api::namespaced(client, &namespace);
    let pod_lp = ListParams::default().labels(&format!("workflows.argoproj.io/workflow={}", name));
    let pods = list_items_paginated(&pod_api, &pod_lp)
        .await
        .map_err(|e| format!("Failed to list Argo Workflow pods: {}", e))?;
    for pod in pods {
        let Some((node_id, _)) = extract_pod_meta(&pod) else {
            continue;
        };
        if !reset_nodes.contains(&node_id) {
            continue;
        }
        let pod_name = pod.metadata.name.unwrap_or_default();
        match pod_api.delete(&pod_name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.code == 404 => {}
            Err(e) => return Err(format!("Failed to delete pod {}: {}", pod_name, e)),
        }
    }

    let updated: DynamicObject = serde_json::from_value(val).map_err(|e| e.to_string())?;

    api.replace(&name, &PostParams::default(), &updated)
        .await
        .map_err(|e| format!("Failed to retry Argo Workflow: {}", e))?;

    Ok(())
}

/// Resubmit an Argo Workflow as a new Workflow run and return the new workflow name.
#[command]
pub async fn resubmit_argo_workflow(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<String, String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client, &namespace, &ar);

    let obj = api
        .get(&name)
        .await
        .map_err(|e| format!("Failed to get Argo Workflow: {}", e))?;
    let val = serde_json::to_value(&obj).map_err(|e| e.to_string())?;
    let new_val = formulate_resubmit_workflow(&val);
    let new_obj: DynamicObject = serde_json::from_value(new_val).map_err(|e| e.to_string())?;

    let created = api
        .create(&PostParams::default(), &new_obj)
        .await
        .map_err(|e| format!("Failed to resubmit Argo Workflow: {}", e))?;

    Ok(created.metadata.name.unwrap_or_default())
}

/// Terminate a running Argo Workflow immediately via `spec.shutdown = "Terminate"`.
#[command]
pub async fn terminate_argo_workflow(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<(), String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client, &namespace, &ar);

    let patch = json!({ "spec": { "shutdown": "Terminate" } });
    api.patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
        .map_err(|e| format!("Failed to terminate Argo Workflow: {}", e))?;

    Ok(())
}

/// Suspend an active Argo Workflow via `spec.suspend = true`.
#[command]
pub async fn suspend_argo_workflow(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<(), String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client, &namespace, &ar);

    let patch = json!({ "spec": { "suspend": true } });
    api.patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
        .map_err(|e| format!("Failed to suspend Argo Workflow: {}", e))?;

    Ok(())
}

/// Resume a suspended Argo Workflow and complete any paused Suspend nodes.
#[command]
pub async fn resume_argo_workflow(
    state: State<'_, AppState>,
    name: String,
    namespace: String,
) -> Result<(), String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;
    let ar = workflow_api_resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client, &namespace, &ar);

    let obj = api
        .get(&name)
        .await
        .map_err(|e| format!("Failed to get Argo Workflow: {}", e))?;
    let mut val = serde_json::to_value(&obj).map_err(|e| e.to_string())?;
    let now_iso = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    if formulate_resume_workflow(&mut val, &now_iso) {
        let updated: DynamicObject = serde_json::from_value(val).map_err(|e| e.to_string())?;
        api.replace(&name, &PostParams::default(), &updated)
            .await
            .map_err(|e| format!("Failed to resume Argo Workflow: {}", e))?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_workflow() -> Value {
        json!({
            "apiVersion": "argoproj.io/v1alpha1",
            "kind": "Workflow",
            "metadata": {
                "name": "etl-pipeline-abc",
                "generateName": "etl-pipeline-",
                "namespace": "argo",
                "uid": "uid-1",
                "creationTimestamp": "2026-11-03T09:11:10Z",
                "labels": {
                    "app": "etl",
                    "workflows.argoproj.io/completed": "true",
                    "workflows.argoproj.io/phase": "Failed"
                },
                "annotations": {
                    "owner": "data-team",
                    "kubectl.kubernetes.io/last-applied-configuration": "{}"
                }
            },
            "spec": {
                "entrypoint": "main-dag",
                "shutdown": "Terminate",
                "suspend": true,
                "workflowTemplateRef": { "name": "etl-template" }
            },
            "status": {
                "phase": "Failed",
                "progress": "1/2",
                "startedAt": "2026-11-03T09:11:10Z",
                "finishedAt": "2026-11-03T09:12:15Z",
                "message": "step failed",
                "nodes": {
                    "etl-pipeline-abc": {
                        "id": "etl-pipeline-abc",
                        "name": "etl-pipeline-abc",
                        "displayName": "etl-pipeline-abc",
                        "type": "DAG",
                        "templateName": "main-dag",
                        "phase": "Failed",
                        "startedAt": "2026-11-03T09:11:10Z",
                        "finishedAt": "2026-11-03T09:12:15Z",
                        "children": ["etl-pipeline-abc-100", "etl-pipeline-abc-200"],
                        "outboundNodes": ["etl-pipeline-abc-200"]
                    },
                    "etl-pipeline-abc-100": {
                        "id": "etl-pipeline-abc-100",
                        "name": "etl-pipeline-abc.extract",
                        "displayName": "extract",
                        "type": "Pod",
                        "templateName": "extract-tpl",
                        "phase": "Succeeded",
                        "startedAt": "2026-11-03T09:11:10Z",
                        "finishedAt": "2026-11-03T09:11:40Z",
                        "boundaryID": "etl-pipeline-abc",
                        "children": ["etl-pipeline-abc-200"]
                    },
                    "etl-pipeline-abc-200": {
                        "id": "etl-pipeline-abc-200",
                        "name": "etl-pipeline-abc.load",
                        "displayName": "load",
                        "type": "Pod",
                        "templateName": "load-tpl",
                        "phase": "Failed",
                        "startedAt": "2026-11-03T09:11:40Z",
                        "finishedAt": "2026-11-03T09:12:15Z",
                        "boundaryID": "etl-pipeline-abc",
                        "message": "Error (exit code 1)"
                    }
                }
            }
        })
    }

    #[test]
    fn parse_workflow_info_extracts_fields_and_duration() {
        let obj: DynamicObject = serde_json::from_value(sample_workflow()).unwrap();
        let now = DateTime::parse_from_rfc3339("2026-11-03T09:20:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let info = parse_workflow_info(&obj, now).expect("should parse");
        assert_eq!(info.name, "etl-pipeline-abc");
        assert_eq!(info.namespace, "argo");
        assert_eq!(info.phase, ArgoWorkflowPhase::Failed);
        assert_eq!(info.progress, "1/2");
        assert_eq!(info.duration_secs, Some(65));
        assert_eq!(info.entrypoint, "main-dag");
        assert_eq!(info.template_ref.as_deref(), Some("etl-template"));
        assert!(info.suspended);
    }

    #[test]
    fn parse_workflow_graph_maps_pods_and_edges() {
        let obj: DynamicObject = serde_json::from_value(sample_workflow()).unwrap();
        let now = DateTime::parse_from_rfc3339("2026-11-03T09:20:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut pod_map = HashMap::new();
        pod_map.insert(
            "etl-pipeline-abc-100".to_string(),
            ResolvedPodMeta {
                pod_name: "etl-pipeline-abc-extract-100".to_string(),
                status_reason: None,
                status_message: None,
                containers: vec![],
            },
        );

        let graph =
            parse_workflow_graph_with_catalog(&obj, &pod_map, &TemplateCatalog::default(), now);
        assert_eq!(graph.nodes.len(), 3);
        assert_eq!(graph.edges.len(), 3);
        let extract = graph
            .nodes
            .iter()
            .find(|n| n.id == "etl-pipeline-abc-100")
            .unwrap();
        assert_eq!(
            extract.pod_name.as_deref(),
            Some("etl-pipeline-abc-extract-100")
        );
        let load = graph
            .nodes
            .iter()
            .find(|n| n.id == "etl-pipeline-abc-200")
            .unwrap();
        assert_eq!(load.pod_name, None);
        assert_eq!(load.duration_secs, Some(35));
    }

    #[test]
    fn expands_planned_dag_tasks_while_workflow_is_at_first_step() {
        let wf_val = json!({
            "apiVersion": "argoproj.io/v1alpha1",
            "kind": "Workflow",
            "metadata": { "name": "run-1", "namespace": "argo" },
            "spec": {
                "entrypoint": "main",
                "templates": [
                    {
                        "name": "main",
                        "dag": {
                            "tasks": [
                                { "name": "extract", "template": "worker" },
                                { "name": "transform", "template": "worker", "depends": "extract.Succeeded" },
                                { "name": "load", "template": "worker", "depends": "(transform.Succeeded || transform.Skipped)" }
                            ]
                        }
                    },
                    { "name": "worker", "container": { "image": "alpine" } }
                ]
            },
            "status": {
                "phase": "Running",
                "nodes": {
                    "run-1": {
                        "id": "run-1",
                        "name": "run-1",
                        "displayName": "run-1",
                        "type": "DAG",
                        "phase": "Running",
                        "children": ["run-1-10"]
                    },
                    "run-1-10": {
                        "id": "run-1-10",
                        "name": "run-1.extract",
                        "displayName": "extract",
                        "type": "Pod",
                        "phase": "Pending",
                        "boundaryID": "run-1"
                    }
                }
            }
        });
        let obj: DynamicObject = serde_json::from_value(wf_val).unwrap();
        let catalog =
            TemplateCatalog::from_workflow_and_refs(&obj, &HashMap::new(), &HashMap::new());
        let graph = parse_workflow_graph_with_catalog(&obj, &HashMap::new(), &catalog, Utc::now());

        let names: HashSet<&str> = graph
            .nodes
            .iter()
            .map(|n| n.display_name.as_str())
            .collect();
        assert_eq!(
            names,
            HashSet::from(["run-1", "extract", "transform", "load"])
        );
        let transform = graph
            .nodes
            .iter()
            .find(|n| n.display_name == "transform")
            .unwrap();
        assert_eq!(transform.phase, "Planned");
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == "run-1-10" && e.target == transform.id));
        let load = graph
            .nodes
            .iter()
            .find(|n| n.display_name == "load")
            .unwrap();
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == transform.id && e.target == load.id));
    }

    #[test]
    fn expands_planned_steps_from_external_workflow_template() {
        let wf_val = json!({
            "apiVersion": "argoproj.io/v1alpha1",
            "kind": "Workflow",
            "metadata": { "name": "steps-run", "namespace": "argo" },
            "spec": { "workflowTemplateRef": { "name": "my-wt" } },
            "status": { "phase": "Pending" }
        });
        let wt_val = json!({
            "spec": {
                "entrypoint": "pipeline",
                "templates": [
                    {
                        "name": "pipeline",
                        "steps": [
                            [{ "name": "prepare", "template": "job" }],
                            [{ "name": "fan-a", "template": "job" }, { "name": "fan-b", "template": "job" }]
                        ]
                    },
                    { "name": "job", "container": { "image": "busybox" } }
                ]
            }
        });

        let obj: DynamicObject = serde_json::from_value(wf_val).unwrap();
        let ext = HashMap::from([("my-wt".to_string(), wt_val)]);
        let catalog = TemplateCatalog::from_workflow_and_refs(&obj, &ext, &HashMap::new());
        let graph = parse_workflow_graph_with_catalog(&obj, &HashMap::new(), &catalog, Utc::now());

        assert_eq!(graph.nodes.len(), 4);
        assert_eq!(graph.edges.len(), 3);
    }

    #[test]
    fn formulate_retry_removes_failed_leaf_pods_and_resets_parents() {
        let mut wf = sample_workflow();
        let reset_nodes = formulate_retry_workflow(&mut wf).unwrap();

        // Regression: the pods of these nodes must be deleted, or Argo reuses
        // the failed pod and the retried node fails again without running.
        assert_eq!(
            reset_nodes,
            HashSet::from(["etl-pipeline-abc-200".to_string()])
        );
        assert_eq!(wf["status"]["phase"], "Running");
        assert!(wf["status"].get("finishedAt").is_none());
        assert!(wf["spec"].get("shutdown").is_none());
        assert!(wf["metadata"]["labels"]
            .get("workflows.argoproj.io/completed")
            .is_none());

        let nodes = wf["status"]["nodes"].as_object().unwrap();
        assert!(nodes.contains_key("etl-pipeline-abc-100"));
        assert!(!nodes.contains_key("etl-pipeline-abc-200"));
        assert_eq!(nodes["etl-pipeline-abc"]["phase"], "Running");
        assert_eq!(
            nodes["etl-pipeline-abc"]["children"],
            json!(["etl-pipeline-abc-100"])
        );
    }

    #[test]
    fn formulate_retry_rejects_succeeded_workflow() {
        let mut wf = sample_workflow();
        wf["status"]["phase"] = json!("Succeeded");
        assert!(formulate_retry_workflow(&mut wf).is_err());
    }

    #[test]
    fn formulate_resubmit_creates_clean_generate_name_spec() {
        let wf = sample_workflow();
        let resub = formulate_resubmit_workflow(&wf);
        assert_eq!(resub["metadata"]["generateName"], "etl-pipeline-");
        assert!(resub["metadata"].get("name").is_none());
        assert!(resub.get("status").is_none());
        assert!(resub["spec"].get("shutdown").is_none());
        assert!(resub["spec"].get("suspend").is_none());
        assert_eq!(resub["metadata"]["labels"]["app"], "etl");
        assert!(resub["metadata"]["labels"]
            .get("workflows.argoproj.io/completed")
            .is_none());
        assert_eq!(resub["metadata"]["annotations"]["owner"], "data-team");
        assert!(resub["metadata"]["annotations"]
            .get("kubectl.kubernetes.io/last-applied-configuration")
            .is_none());
    }

    #[test]
    fn formulate_resume_clears_suspend_and_completes_suspend_nodes() {
        let mut wf = json!({
            "spec": { "suspend": true },
            "status": {
                "nodes": {
                    "wf-suspend": { "id": "wf-suspend", "type": "Suspend", "phase": "Running" }
                }
            }
        });
        assert!(formulate_resume_workflow(&mut wf, "2026-11-03T10:00:00Z"));
        assert!(wf["spec"].get("suspend").is_none());
        assert_eq!(wf["status"]["nodes"]["wf-suspend"]["phase"], "Succeeded");
        assert_eq!(
            wf["status"]["nodes"]["wf-suspend"]["finishedAt"],
            "2026-11-03T10:00:00Z"
        );
    }
}
