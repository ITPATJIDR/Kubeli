use crate::commands::metrics::{parse_cpu_to_nanocores, parse_memory_to_bytes};
use crate::k8s::AppState;
use k8s_openapi::api::apps::v1::{Deployment, ReplicaSet, StatefulSet};
use k8s_openapi::api::core::v1::{
    ConfigMap, Namespace, Node, PersistentVolumeClaim, Pod, PodSpec, PodTemplateSpec, Service,
};
use k8s_openapi::api::networking::v1::{Ingress, NetworkPolicy};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kube::api::{Api, ApiResource, DynamicObject, GroupVersionKind, ListParams, PartialObjectMeta};
use kube::ResourceExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tauri::{command, State};

/// Node types for the resource diagram
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum NodeType {
    Namespace,
    Ingress,
    Gateway,
    Service,
    Deployment,
    Pod,
    External,
    #[serde(rename = "cloud_service")]
    CloudService,
}

/// Node status for visual indicators
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum NodeStatus {
    Healthy,
    Warning,
    Error,
    Unknown,
}

/// Edge types for relationship visualization
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum EdgeType {
    Owns,     // OwnerReference / parent-child relationship
    Contains, // Namespace contains resources
    Routes,   // Ingress routes traffic to Service
    Selects,  // Service selects Pods via labels
    #[serde(rename = "cross_namespace")]
    CrossNamespace, // Cross-namespace Service/Pod/NetworkPolicy connection
    #[serde(rename = "connects_to")]
    ConnectsTo, // Workload/Service -> External Cloud Service (S3, DynamoDB, RDS, etc.)
}

/// A node in the resource graph
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphNode {
    pub id: String,
    pub uid: String,
    pub name: String,
    pub namespace: Option<String>,
    pub node_type: NodeType,
    pub status: NodeStatus,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub labels: HashMap<String, String>,
    pub parent_id: Option<String>, // For sub-flow grouping (React Flow parent node)
    // Additional metadata for display
    pub ready_status: Option<String>, // e.g., "2/3" for pods
    pub replicas: Option<String>,     // e.g., "3/3" for deployments
    #[serde(default)]
    pub subtitle: Option<String>, // e.g., "ClusterIP :80" or ingress host
    // Sub-flow properties
    pub is_group: bool,             // True for group container nodes
    pub child_count: Option<usize>, // Number of direct children for group sizing
    // Cost & cloud service metadata
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_monthly_cost: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_service_kind: Option<String>,
}

/// An edge connecting two nodes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphEdge {
    pub id: String,
    pub source: String, // Node ID
    pub target: String, // Node ID
    pub edge_type: EdgeType,
    pub label: Option<String>,
}

/// Complete graph data structure
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphData {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_monthly_cost: Option<f64>,
}

/// Helper function to convert BTreeMap to HashMap
fn btree_to_hashmap(btree: Option<BTreeMap<String, String>>) -> HashMap<String, String> {
    btree.map(|b| b.into_iter().collect()).unwrap_or_default()
}

/// Determine pod status
fn get_pod_status(pod: &Pod) -> NodeStatus {
    let status = pod.status.as_ref();
    let phase = status.and_then(|s| s.phase.as_ref()).map(|s| s.as_str());

    match phase {
        Some("Running") => {
            let container_statuses = status.and_then(|s| s.container_statuses.as_ref());
            if let Some(statuses) = container_statuses {
                if statuses.iter().all(|cs| cs.ready) {
                    NodeStatus::Healthy
                } else {
                    NodeStatus::Warning
                }
            } else {
                NodeStatus::Healthy
            }
        }
        Some("Succeeded") => NodeStatus::Healthy,
        Some("Pending") => NodeStatus::Warning,
        Some("Failed") => NodeStatus::Error,
        _ => NodeStatus::Unknown,
    }
}

/// Determine deployment status
fn get_deployment_status(deployment: &Deployment) -> NodeStatus {
    let status = deployment.status.as_ref();
    let ready = status.and_then(|s| s.ready_replicas).unwrap_or(0);
    let desired = deployment
        .spec
        .as_ref()
        .and_then(|s| s.replicas)
        .unwrap_or(0);
    workload_status(ready, desired)
}

/// Status from ready/desired replicas. desired == 0 is an intentional
/// scale-to-zero, not an unknown state, so it renders as healthy (not grey).
fn workload_status(ready: i32, desired: i32) -> NodeStatus {
    if ready >= desired {
        NodeStatus::Healthy
    } else if ready > 0 {
        NodeStatus::Warning
    } else {
        NodeStatus::Error
    }
}

/// Extract backend service names -> list of path labels referenced by an Ingress.
fn extract_ingress_service_refs(ingress: &Ingress) -> BTreeMap<String, Vec<String>> {
    let mut refs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let Some(spec) = ingress.spec.as_ref() else {
        return refs;
    };

    if let Some(svc) = spec
        .default_backend
        .as_ref()
        .and_then(|b| b.service.as_ref())
    {
        refs.entry(svc.name.clone())
            .or_default()
            .push("*".to_string());
    }

    if let Some(rules) = spec.rules.as_ref() {
        for rule in rules {
            if let Some(http) = rule.http.as_ref() {
                for path in &http.paths {
                    if let Some(svc) = path.backend.service.as_ref() {
                        let path_label = path.path.clone().unwrap_or_else(|| "/".to_string());
                        let entry = refs.entry(svc.name.clone()).or_default();
                        if !entry.contains(&path_label) {
                            entry.push(path_label);
                        }
                    }
                }
            }
        }
    }

    refs
}

/// Format up to 2 unique Ingress hosts as a short subtitle.
fn extract_ingress_hosts(ingress: &Ingress) -> Option<String> {
    let rules = ingress.spec.as_ref()?.rules.as_ref()?;
    let mut hosts: Vec<String> = Vec::new();
    for rule in rules {
        if let Some(host) = rule.host.as_ref().filter(|h| !h.is_empty()) {
            if !hosts.contains(host) {
                hosts.push(host.clone());
            }
        }
    }
    if hosts.is_empty() {
        return None;
    }
    if hosts.len() <= 2 {
        Some(hosts.join(", "))
    } else {
        Some(format!("{}, {} +{}", hosts[0], hosts[1], hosts.len() - 2))
    }
}

/// Format Service type and primary ports as a short subtitle.
fn format_service_subtitle(service: &Service) -> Option<String> {
    let spec = service.spec.as_ref()?;
    let svc_type = spec.type_.as_deref().unwrap_or("ClusterIP");
    let ports: Vec<String> = spec
        .ports
        .as_deref()
        .unwrap_or_default()
        .iter()
        .take(2)
        .map(|p| format!(":{}", p.port))
        .collect();
    if ports.is_empty() {
        Some(svc_type.to_string())
    } else {
        Some(format!("{} {}", svc_type, ports.join(",")))
    }
}

/// Return true when a Service's non-empty selector matches all key-value pairs in pod_labels.
fn service_matches_pod(service: &Service, pod_labels: &HashMap<String, String>) -> bool {
    let Some(selector) = service.spec.as_ref().and_then(|s| s.selector.as_ref()) else {
        return false;
    };
    if selector.is_empty() {
        return false;
    }
    selector
        .iter()
        .all(|(k, v)| pod_labels.get(k).is_some_and(|pv| pv == v))
}

fn get_ingress_status(
    backend_services: &[String],
    existing_services: &HashSet<(String, String)>,
    ns: &str,
) -> NodeStatus {
    if backend_services.is_empty() {
        return NodeStatus::Unknown;
    }
    let all_exist = backend_services
        .iter()
        .all(|svc_name| existing_services.contains(&(ns.to_string(), svc_name.clone())));
    if all_exist {
        NodeStatus::Healthy
    } else {
        NodeStatus::Warning
    }
}

fn get_service_status(service: &Service, matched_pod_statuses: &[&NodeStatus]) -> NodeStatus {
    let spec = service.spec.as_ref();
    if spec.and_then(|s| s.type_.as_deref()) == Some("ExternalName") {
        return NodeStatus::Healthy;
    }
    let has_selector = spec
        .and_then(|s| s.selector.as_ref())
        .is_some_and(|sel| !sel.is_empty());
    if !has_selector {
        return NodeStatus::Unknown;
    }
    if matched_pod_statuses.is_empty() {
        return NodeStatus::Warning;
    }
    if matched_pod_statuses
        .iter()
        .any(|s| matches!(s, NodeStatus::Healthy))
    {
        NodeStatus::Healthy
    } else {
        NodeStatus::Warning
    }
}

fn is_valid_k8s_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

/// Extract cross-namespace `(service_name, namespace)` pairs from a text string
/// (Service `externalName`, Pod `env[].value`, or container `args`).
fn extract_cross_ns_dns_refs(
    text: &str,
    current_ns: &str,
    allow_two_part: bool,
    known_namespaces: &HashSet<String>,
) -> Vec<(String, String)> {
    let mut results = Vec::new();
    for raw_token in text.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '"' | '\'' | ',' | ';' | '/' | '?' | '@' | ':' | '(' | ')' | '[' | ']' | '='
            )
    }) {
        let token = raw_token.trim_matches('.').to_ascii_lowercase();
        if token.is_empty() || !token.contains('.') {
            continue;
        }

        let target_pair = if let Some(prefix) = token.strip_suffix(".svc.cluster.local") {
            prefix.split_once('.')
        } else if let Some(prefix) = token.strip_suffix(".svc") {
            prefix.split_once('.')
        } else if allow_two_part {
            token
                .split_once('.')
                .filter(|(_, ns)| known_namespaces.contains(*ns))
        } else {
            None
        };

        if let Some((svc, ns)) = target_pair {
            if !svc.contains('.')
                && !ns.contains('.')
                && ns != current_ns
                && is_valid_k8s_label(svc)
                && is_valid_k8s_label(ns)
            {
                let pair = (svc.to_string(), ns.to_string());
                if !results.contains(&pair) {
                    results.push(pair);
                }
            }
        }
    }
    results
}

fn extract_pod_cross_ns_refs(
    pod: &Pod,
    pod_ns: &str,
    known_namespaces: &HashSet<String>,
) -> Vec<(String, String)> {
    let mut refs = Vec::new();
    let Some(spec) = pod.spec.as_ref() else {
        return refs;
    };

    let containers = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten());

    for c in containers {
        if let Some(envs) = c.env.as_ref() {
            for env in envs {
                if let Some(val) = env.value.as_deref() {
                    for pair in extract_cross_ns_dns_refs(val, pod_ns, false, known_namespaces) {
                        if !refs.contains(&pair) {
                            refs.push(pair);
                        }
                    }
                }
            }
        }
        if let Some(args) = c.args.as_ref() {
            for arg in args {
                for pair in extract_cross_ns_dns_refs(arg, pod_ns, false, known_namespaces) {
                    if !refs.contains(&pair) {
                        refs.push(pair);
                    }
                }
            }
        }
    }
    refs
}

const HOURS_PER_MONTH: f64 = 730.0;
const DEFAULT_CPU_HOURLY_USD: f64 = 0.0416;
const DEFAULT_MEM_GIB_HOURLY_USD: f64 = 0.0045;
const DEFAULT_PVC_GIB_MONTHLY_USD: f64 = 0.08;
const DEFAULT_LOAD_BALANCER_MONTHLY_USD: f64 = 18.25;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CloudServiceRef {
    provider: &'static str,
    kind: &'static str,
    name: String,
    subtitle: String,
}

fn sanitize_cloud_token(raw: &str) -> String {
    let trimmed = raw
        .trim_matches(|c: char| matches!(c, '"' | '\'' | ',' | ';' | '(' | ')' | '[' | ']' | '.'));
    // Strip scheme + optional user:pass@ so secrets in DSNs never leak into diagram subtitles.
    let without_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(trimmed);
    let without_creds = without_scheme
        .rsplit_once('@')
        .map(|(_, host_part)| host_part)
        .unwrap_or(without_scheme);
    without_creds
        .split(['?', '#'])
        .next()
        .unwrap_or(without_creds)
        .to_string()
}

fn sanitize_id_part(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect()
}

fn extract_cloud_services_from_text(text: &str) -> Vec<CloudServiceRef> {
    let mut results = Vec::new();

    for raw_token in text.split(|c: char| {
        c.is_whitespace() || matches!(c, ',' | ';' | '"' | '\'' | '(' | ')' | '[' | ']')
    }) {
        let trimmed = raw_token.trim();
        if trimmed.is_empty() {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();

        let matched: Option<CloudServiceRef> = if let Some(rest) = lower.strip_prefix("s3://") {
            let bucket = rest.split('/').next().unwrap_or("").trim_matches('.');
            (!bucket.is_empty()).then(|| CloudServiceRef {
                provider: "aws",
                kind: "S3",
                name: bucket.to_string(),
                subtitle: format!("s3://{}", bucket),
            })
        } else if let Some(rest) = lower.strip_prefix("gs://") {
            let bucket = rest.split('/').next().unwrap_or("").trim_matches('.');
            (!bucket.is_empty()).then(|| CloudServiceRef {
                provider: "gcp",
                kind: "GCS",
                name: bucket.to_string(),
                subtitle: format!("gs://{}", bucket),
            })
        } else if lower.starts_with("arn:aws:s3:::") {
            let bucket = lower
                .trim_start_matches("arn:aws:s3:::")
                .split('/')
                .next()
                .unwrap_or("");
            (!bucket.is_empty()).then(|| CloudServiceRef {
                provider: "aws",
                kind: "S3",
                name: bucket.to_string(),
                subtitle: format!("arn:aws:s3:::{}", bucket),
            })
        } else if lower.starts_with("arn:aws:dynamodb:") {
            let table = lower
                .split(":table/")
                .nth(1)
                .and_then(|s| s.split('/').next())
                .unwrap_or("dynamodb");
            Some(CloudServiceRef {
                provider: "aws",
                kind: "DynamoDB",
                name: table.to_string(),
                subtitle: format!("DynamoDB table: {}", table),
            })
        } else if lower.starts_with("arn:aws:sqs:") {
            let queue = lower.rsplit(':').next().unwrap_or("sqs");
            Some(CloudServiceRef {
                provider: "aws",
                kind: "SQS",
                name: queue.to_string(),
                subtitle: format!("SQS queue: {}", queue),
            })
        } else if lower.starts_with("arn:aws:sns:") {
            let topic = lower.rsplit(':').next().unwrap_or("sns");
            Some(CloudServiceRef {
                provider: "aws",
                kind: "SNS",
                name: topic.to_string(),
                subtitle: format!("SNS topic: {}", topic),
            })
        } else {
            let clean = sanitize_cloud_token(trimmed);
            let clean_lower = clean.to_ascii_lowercase();
            let host_with_port = clean_lower.split('/').next().unwrap_or("");
            let host = host_with_port.split(':').next().unwrap_or("");
            let path = clean_lower.split_once('/').map(|(_, p)| p).unwrap_or("");

            if host.ends_with(".amazonaws.com") {
                if let Some((bucket, rest)) = host.split_once(".s3.") {
                    (!bucket.is_empty() && !rest.is_empty()).then(|| CloudServiceRef {
                        provider: "aws",
                        kind: "S3",
                        name: bucket.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.starts_with("s3.") || host == "s3.amazonaws.com" {
                    let bucket = path
                        .split('/')
                        .next()
                        .filter(|s| !s.is_empty())
                        .unwrap_or(host);
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "S3",
                        name: bucket.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.starts_with("dynamodb.") {
                    let region = host.split('.').nth(1).unwrap_or("aws");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "DynamoDB",
                        name: format!("dynamodb-{}", region),
                        subtitle: host.to_string(),
                    })
                } else if host.ends_with(".rds.amazonaws.com") {
                    let db_id = host.split('.').next().unwrap_or("rds");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "RDS",
                        name: db_id.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.ends_with(".cache.amazonaws.com") {
                    let cluster = host.split('.').next().unwrap_or("elasticache");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "ElastiCache",
                        name: cluster.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.starts_with("sqs.") {
                    let queue = path
                        .rsplit('/')
                        .next()
                        .filter(|s| !s.is_empty())
                        .unwrap_or(host);
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "SQS",
                        name: queue.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.starts_with("sns.") {
                    let region = host.split('.').nth(1).unwrap_or("aws");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "SNS",
                        name: format!("sns-{}", region),
                        subtitle: host.to_string(),
                    })
                } else if host.ends_with(".es.amazonaws.com")
                    || host.ends_with(".aoss.amazonaws.com")
                {
                    let domain = host.split('.').next().unwrap_or("opensearch");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "OpenSearch",
                        name: domain.to_string(),
                        subtitle: host.to_string(),
                    })
                } else if host.contains(".kafka.") {
                    let cluster = host.split('.').next().unwrap_or("msk");
                    Some(CloudServiceRef {
                        provider: "aws",
                        kind: "MSK",
                        name: cluster.to_string(),
                        subtitle: host.to_string(),
                    })
                } else {
                    None
                }
            } else if host == "storage.googleapis.com" {
                let bucket = path
                    .split('/')
                    .next()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("gcs");
                Some(CloudServiceRef {
                    provider: "gcp",
                    kind: "GCS",
                    name: bucket.to_string(),
                    subtitle: host.to_string(),
                })
            } else if host.ends_with(".sql.goog") {
                let inst = host.split('.').next().unwrap_or("cloudsql");
                Some(CloudServiceRef {
                    provider: "gcp",
                    kind: "Cloud SQL",
                    name: inst.to_string(),
                    subtitle: host.to_string(),
                })
            } else if host == "pubsub.googleapis.com" {
                Some(CloudServiceRef {
                    provider: "gcp",
                    kind: "Pub/Sub",
                    name: "pubsub".to_string(),
                    subtitle: host.to_string(),
                })
            } else if let Some(acct) = host.strip_suffix(".blob.core.windows.net") {
                (!acct.is_empty()).then(|| CloudServiceRef {
                    provider: "azure",
                    kind: "Azure Blob",
                    name: acct.to_string(),
                    subtitle: host.to_string(),
                })
            } else if let Some(srv) = host.strip_suffix(".database.windows.net") {
                (!srv.is_empty()).then(|| CloudServiceRef {
                    provider: "azure",
                    kind: "Azure SQL",
                    name: srv.to_string(),
                    subtitle: host.to_string(),
                })
            } else if let Some(ns) = host.strip_suffix(".servicebus.windows.net") {
                (!ns.is_empty()).then(|| CloudServiceRef {
                    provider: "azure",
                    kind: "Service Bus",
                    name: ns.to_string(),
                    subtitle: host.to_string(),
                })
            } else if let Some(cache) = host.strip_suffix(".redis.cache.windows.net") {
                (!cache.is_empty()).then(|| CloudServiceRef {
                    provider: "azure",
                    kind: "Azure Redis",
                    name: cache.to_string(),
                    subtitle: host.to_string(),
                })
            } else {
                None
            }
        };

        if let Some(item) = matched {
            if !results.contains(&item) {
                results.push(item);
            }
        }
    }

    results
}

/// Cloud services a pod spec talks to: env (name + value), args, and the
/// ConfigMaps it consumes. Works on a live Pod's spec or a workload template,
/// so scaled-to-zero (0/0) workloads still show their S3/RDS/... targets.
fn extract_cloud_services_from_pod_spec(
    spec: Option<&PodSpec>,
    ns: &str,
    config_maps: &ConfigMapIndex,
) -> Vec<CloudServiceRef> {
    let mut refs = Vec::new();
    let Some(spec) = spec else {
        return refs;
    };
    let push_all = |items: Vec<CloudServiceRef>, refs: &mut Vec<CloudServiceRef>| {
        for item in items {
            if !refs.contains(&item) {
                refs.push(item);
            }
        }
    };

    for c in spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
    {
        for env in c.env.iter().flatten() {
            if let Some(val) = env.value.as_deref() {
                push_all(cloud_services_from_key_value(&env.name, val), &mut refs);
            }
        }
        for arg in c.args.iter().flatten() {
            push_all(extract_cloud_services_from_text(arg), &mut refs);
        }
    }
    for (key, value) in configmap_entries_for_pod_spec(spec, ns, config_maps) {
        push_all(cloud_services_from_key_value(key, value), &mut refs);
    }
    refs
}

/// Like `extract_cloud_services_from_text`, plus a key-name rule for bare
/// names that carry no scheme or host, e.g. `S3_BUCKET=my-bucket`.
fn cloud_services_from_key_value(key: &str, value: &str) -> Vec<CloudServiceRef> {
    let found = extract_cloud_services_from_text(value);
    if !found.is_empty() {
        return found;
    }
    let key = key.to_ascii_uppercase();
    let name = value.trim().to_ascii_lowercase();
    // Only the bucket itself (`S3_BUCKET`, `UPLOAD_BUCKET_NAME`), not
    // `S3_BUCKET_REGION=ap-southeast-1` or `S3_BUCKET_PREFIX=...`.
    let names_a_bucket = key.ends_with("BUCKET") || key.ends_with("BUCKET_NAME");
    if !names_a_bucket || !is_bucket_name(&name) {
        return found;
    }
    let is_gcs = ["GCS", "GCP", "GOOGLE", "GS_"]
        .iter()
        .any(|k| key.contains(k));
    vec![if is_gcs {
        CloudServiceRef {
            provider: "gcp",
            kind: "GCS",
            subtitle: format!("gs://{}", name),
            name,
        }
    } else {
        CloudServiceRef {
            provider: "aws",
            kind: "S3",
            subtitle: format!("s3://{}", name),
            name,
        }
    }]
}

/// S3/GCS bucket naming: 3-63 chars of [a-z0-9.-], starting and ending alphanumeric.
fn is_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'.')
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
}

fn attach_cloud_service_edge(
    cloud_nodes: &mut HashMap<String, GraphNode>,
    edges: &mut Vec<GraphEdge>,
    seen_edges: &mut HashSet<String>,
    source_id: &str,
    cloud_ref: &CloudServiceRef,
) {
    let cloud_id = format!(
        "cloud-{}-{}-{}",
        cloud_ref.provider,
        sanitize_id_part(cloud_ref.kind),
        sanitize_id_part(&cloud_ref.name)
    );
    cloud_nodes
        .entry(cloud_id.clone())
        .or_insert_with(|| GraphNode {
            id: cloud_id.clone(),
            uid: cloud_id.clone(),
            name: cloud_ref.name.clone(),
            namespace: None,
            node_type: NodeType::CloudService,
            status: NodeStatus::Healthy,
            labels: HashMap::new(),
            parent_id: None,
            ready_status: None,
            replicas: None,
            subtitle: Some(cloud_ref.subtitle.clone()),
            is_group: false,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: Some(cloud_ref.provider.to_string()),
            cloud_service_kind: Some(cloud_ref.kind.to_string()),
        });
    let edge_id = format!("edge-{}-to-{}", source_id, cloud_id);
    if seen_edges.insert(edge_id.clone()) {
        edges.push(GraphEdge {
            id: edge_id,
            source: source_id.to_string(),
            target: cloud_id,
            edge_type: EdgeType::ConnectsTo,
            label: Some(cloud_ref.kind.to_string()),
        });
    }
}

fn extract_same_ns_service_refs_from_pod_spec(
    spec: Option<&PodSpec>,
    current_ns: &str,
    services_in_ns: &HashSet<String>,
    config_maps: &ConfigMapIndex,
) -> Vec<String> {
    let mut results = Vec::new();
    let Some(spec) = spec else {
        return results;
    };
    if services_in_ns.is_empty() {
        return results;
    }

    let containers = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten());

    let mut scan_text = |text: &str| {
        for raw_token in text.split(|c: char| {
            c.is_whitespace()
                || matches!(
                    c,
                    '"' | '\'' | ',' | ';' | '/' | '?' | '@' | ':' | '(' | ')' | '[' | ']' | '='
                )
        }) {
            let token = raw_token.trim_matches('.').to_ascii_lowercase();
            if token.is_empty() {
                continue;
            }
            let candidate = if let Some(prefix) = token.strip_suffix(".svc.cluster.local") {
                prefix
                    .split_once('.')
                    .filter(|(_, ns)| *ns == current_ns)
                    .map(|(svc, _)| svc)
            } else if let Some(prefix) = token.strip_suffix(".svc") {
                prefix
                    .split_once('.')
                    .filter(|(_, ns)| *ns == current_ns)
                    .map(|(svc, _)| svc)
            } else if let Some((svc, ns)) = token.split_once('.') {
                (ns == current_ns).then_some(svc)
            } else {
                Some(token.as_str())
            };

            if let Some(svc) = candidate {
                if services_in_ns.contains(svc) {
                    let svc_str = svc.to_string();
                    if !results.contains(&svc_str) {
                        results.push(svc_str);
                    }
                }
            }
        }
    };

    for c in containers {
        if let Some(envs) = c.env.as_ref() {
            for env in envs {
                if let Some(val) = env.value.as_deref() {
                    scan_text(val);
                }
            }
        }
        if let Some(args) = c.args.as_ref() {
            for arg in args {
                scan_text(arg);
            }
        }
    }

    for (_, value) in configmap_entries_for_pod_spec(spec, current_ns, config_maps) {
        configmap_value_service_refs(value, current_ns, services_in_ns, &mut results);
    }

    results
}

/// ConfigMap data keyed by (namespace, name). Kept in memory only to find
/// Service hostnames; the values never leave the backend.
type ConfigMapIndex = HashMap<(String, String), BTreeMap<String, String>>;

/// Upper bound on the ConfigMap text scanned per value (large bundles are skipped).
const MAX_CONFIGMAP_VALUE_BYTES: usize = 256 * 1024;

fn index_config_maps(config_maps: Vec<ConfigMap>) -> ConfigMapIndex {
    config_maps
        .into_iter()
        .filter_map(|cm| {
            let ns = cm.metadata.namespace.clone()?;
            let name = cm.metadata.name.clone()?;
            let data: BTreeMap<String, String> = cm
                .data
                .unwrap_or_default()
                .into_iter()
                .filter(|(_, v)| v.len() <= MAX_CONFIGMAP_VALUE_BYTES)
                .collect();
            Some(((ns, name), data))
        })
        .collect()
}

/// `(key, value)` entries of the ConfigMaps a pod spec consumes: `envFrom`,
/// `env[].valueFrom.configMapKeyRef` (keyed by the env var name), and
/// `configMap` / projected volumes (e.g. a mounted nginx config).
fn configmap_entries_for_pod_spec<'a>(
    spec: &'a PodSpec,
    ns: &str,
    config_maps: &'a ConfigMapIndex,
) -> Vec<(&'a str, &'a str)> {
    let mut whole_maps: Vec<&str> = Vec::new();
    let mut values: Vec<(&'a str, &'a str)> = Vec::new();
    let lookup = |name: &str| config_maps.get(&(ns.to_string(), name.to_string()));

    for c in spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
    {
        for env_from in c.env_from.iter().flatten() {
            if let Some(r) = env_from.config_map_ref.as_ref() {
                whole_maps.push(r.name.as_str());
            }
        }
        for env in c.env.iter().flatten() {
            let Some(key_ref) = env
                .value_from
                .as_ref()
                .and_then(|v| v.config_map_key_ref.as_ref())
            else {
                continue;
            };
            if let Some(v) = lookup(&key_ref.name).and_then(|d| d.get(&key_ref.key)) {
                values.push((env.name.as_str(), v.as_str()));
            }
        }
    }
    for vol in spec.volumes.iter().flatten() {
        if let Some(cm) = vol.config_map.as_ref() {
            whole_maps.push(cm.name.as_str());
        }
        if let Some(projected) = vol.projected.as_ref() {
            for src in projected.sources.iter().flatten() {
                if let Some(cm) = src.config_map.as_ref() {
                    whole_maps.push(cm.name.as_str());
                }
            }
        }
    }

    whole_maps.sort_unstable();
    whole_maps.dedup();
    for name in whole_maps {
        if let Some(data) = lookup(name) {
            values.extend(data.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        }
    }
    values
}

/// Finds same-namespace Service names used as a host inside ConfigMap text.
/// Stricter than the env/args scan because config files contain many plain
/// words (`location /api`): a name only counts when the whole value is the
/// name, or it is used like a host (`//svc`, `svc:8080`, `svc.<ns>[.svc...]`).
fn configmap_value_service_refs(
    value: &str,
    current_ns: &str,
    services_in_ns: &HashSet<String>,
    out: &mut Vec<String>,
) {
    let lower = value.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let trimmed = lower.trim();
    let is_name_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';

    let mut candidates: Vec<&String> = services_in_ns.iter().collect();
    candidates.sort_unstable();
    for svc in candidates {
        if out.contains(svc) {
            continue;
        }
        let used_as_host = trimmed == svc.as_str()
            || lower.match_indices(svc.as_str()).any(|(i, _)| {
                let end = i + svc.len();
                if i > 0 && (is_name_byte(bytes[i - 1]) || bytes[i - 1] == b'.') {
                    return false;
                }
                if end < bytes.len() && is_name_byte(bytes[end]) {
                    return false;
                }
                let after = &lower[end..];
                if let Some(rest) = after.strip_prefix('.') {
                    // Qualified name: only when it points at this namespace.
                    return rest.strip_prefix(current_ns).is_some_and(|tail| {
                        !tail.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '-')
                    });
                }
                let after_scheme = i >= 2 && &bytes[i - 2..i] == b"//";
                let port_follows = after
                    .strip_prefix(':')
                    .is_some_and(|r| r.starts_with(|c: char| c.is_ascii_digit()));
                after_scheme || port_follows
            });
        if used_as_host {
            out.push(svc.clone());
        }
    }
}

/// A non-Deployment workload (Argo Rollout, StatefulSet) drawn like a Deployment group.
struct WorkloadInput {
    kind: &'static str,
    id_prefix: &'static str,
    name: String,
    ns: String,
    uid: String,
    ready: i32,
    desired: i32,
    template_labels: HashMap<String, String>,
    template_spec: Option<PodSpec>,
}

fn workload_from_statefulset(sts: &StatefulSet) -> WorkloadInput {
    let spec = sts.spec.as_ref();
    WorkloadInput {
        kind: "StatefulSet",
        id_prefix: "sts",
        name: sts.name_any(),
        ns: sts.namespace().unwrap_or_default(),
        uid: sts.metadata.uid.clone().unwrap_or_default(),
        ready: sts
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or(0),
        desired: spec.and_then(|s| s.replicas).unwrap_or(1),
        template_labels: spec
            .and_then(|s| s.template.metadata.as_ref())
            .map(|m| btree_to_hashmap(m.labels.clone()))
            .unwrap_or_default(),
        template_spec: spec.and_then(|s| s.template.spec.clone()),
    }
}

/// Argo Rollout (`argoproj.io/v1alpha1`). The pod template is either inline
/// (`spec.template`) or borrowed from a Deployment via `spec.workloadRef`.
fn workload_from_rollout(obj: &DynamicObject, deployments: &[Deployment]) -> WorkloadInput {
    let ns = obj.namespace().unwrap_or_default();
    let spec = obj.data.get("spec");
    let as_i32 = |v: Option<&serde_json::Value>| v.and_then(|v| v.as_i64()).map(|n| n as i32);

    let mut template: Option<PodTemplateSpec> = spec
        .and_then(|s| s.get("template"))
        .and_then(|t| serde_json::from_value(t.clone()).ok());
    if template.is_none() {
        let workload_ref = spec.and_then(|s| s.get("workloadRef"));
        let is_deploy_ref = workload_ref
            .and_then(|w| w.get("kind"))
            .and_then(|k| k.as_str())
            == Some("Deployment");
        if let Some(ref_name) = workload_ref
            .filter(|_| is_deploy_ref)
            .and_then(|w| w.get("name"))
            .and_then(|n| n.as_str())
        {
            template = deployments
                .iter()
                .find(|d| d.namespace().as_deref() == Some(ns.as_str()) && d.name_any() == ref_name)
                .and_then(|d| d.spec.as_ref())
                .map(|s| s.template.clone());
        }
    }

    WorkloadInput {
        kind: "Rollout",
        id_prefix: "rollout",
        name: obj.name_any(),
        uid: obj.metadata.uid.clone().unwrap_or_default(),
        ready: as_i32(obj.data.get("status").and_then(|s| s.get("readyReplicas"))).unwrap_or(0),
        desired: as_i32(spec.and_then(|s| s.get("replicas"))).unwrap_or(1),
        template_labels: template
            .as_ref()
            .and_then(|t| t.metadata.as_ref())
            .map(|m| btree_to_hashmap(m.labels.clone()))
            .unwrap_or_default(),
        template_spec: template.and_then(|t| t.spec),
        ns,
    }
}

fn rates_for_instance_type(instance_type: &str) -> (f64, f64) {
    let lower = instance_type.to_ascii_lowercase();
    if lower.starts_with("t3") || lower.starts_with("t4g") {
        (0.036, 0.0040)
    } else if lower.starts_with("c5") || lower.starts_with("c6") || lower.starts_with("c7") {
        (0.038, 0.0035)
    } else if lower.starts_with("r5") || lower.starts_with("r6") || lower.starts_with("r7") {
        (0.048, 0.0060)
    } else if lower.starts_with("e2") || lower.starts_with("n2") {
        (0.034, 0.0045)
    } else if lower.starts_with("standard_d") || lower.starts_with("m5") || lower.starts_with("m6")
    {
        (0.042, 0.0045)
    } else {
        (DEFAULT_CPU_HOURLY_USD, DEFAULT_MEM_GIB_HOURLY_USD)
    }
}

fn infer_node_pricing(nodes: &[Node]) -> (f64, f64) {
    let mut cpu_sum = 0.0;
    let mut mem_sum = 0.0;
    let mut count = 0usize;

    for node in nodes {
        let labels = node.metadata.labels.as_ref();
        let instance_type = labels
            .and_then(|l| {
                l.get("node.kubernetes.io/instance-type")
                    .or_else(|| l.get("beta.kubernetes.io/instance-type"))
            })
            .map(String::as_str);
        if let Some(it) = instance_type {
            let (c, m) = rates_for_instance_type(it);
            cpu_sum += c;
            mem_sum += m;
            count += 1;
        }
    }

    if count == 0 {
        (DEFAULT_CPU_HOURLY_USD, DEFAULT_MEM_GIB_HOURLY_USD)
    } else {
        (cpu_sum / count as f64, mem_sum / count as f64)
    }
}

fn round_cents(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn classify_lb_endpoint(address: &str, hint: Option<&str>) -> (&'static str, &'static str) {
    let addr = address.to_ascii_lowercase();
    let h = hint.unwrap_or("").to_ascii_lowercase();

    if addr.contains(".elb.")
        || addr.ends_with(".amazonaws.com")
        || h.contains("alb")
        || h.contains("nlb")
    {
        if h.contains("alb") || addr.starts_with("k8s-") {
            ("aws", "ALB")
        } else if h.contains("nlb") || addr.contains("-nlb") {
            ("aws", "NLB")
        } else {
            ("aws", "ELB")
        }
    } else if h.contains("gce") || h.contains("gke") {
        ("gcp", "Cloud LB")
    } else if h.contains("azure") || h.contains("aks") {
        ("azure", "Azure LB")
    } else if h.contains("nginx") {
        ("cloud", "NGINX LB")
    } else if h.contains("traefik") {
        ("cloud", "Traefik LB")
    } else {
        ("cloud", "External LB")
    }
}

#[allow(clippy::too_many_arguments)]
fn attach_external_lb_edge(
    cloud_nodes: &mut HashMap<String, GraphNode>,
    edges: &mut Vec<GraphEdge>,
    seen_edges: &mut HashSet<String>,
    address: &str,
    hint: Option<&str>,
    target_id: &str,
    edge_label: Option<&str>,
) {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return;
    }
    let (provider, kind) = classify_lb_endpoint(trimmed, hint);
    let short_name = trimmed
        .split('.')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(trimmed);
    let lb_id = format!("cloud-lb-{}", sanitize_id_part(trimmed));

    cloud_nodes
        .entry(lb_id.clone())
        .or_insert_with(|| GraphNode {
            id: lb_id.clone(),
            uid: lb_id.clone(),
            name: short_name.to_string(),
            namespace: None,
            node_type: NodeType::CloudService,
            status: NodeStatus::Healthy,
            labels: HashMap::new(),
            parent_id: None,
            ready_status: None,
            replicas: None,
            subtitle: Some(trimmed.to_string()),
            is_group: false,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: Some(provider.to_string()),
            cloud_service_kind: Some(kind.to_string()),
        });

    let edge_id = format!("edge-{}-to-{}", lb_id, target_id);
    if seen_edges.insert(edge_id.clone()) {
        edges.push(GraphEdge {
            id: edge_id,
            source: lb_id,
            target: target_id.to_string(),
            edge_type: EdgeType::Routes,
            label: edge_label.map(str::to_string),
        });
    }
}

async fn list_dynamic_scoped(
    client: &kube::Client,
    group: &str,
    version: &str,
    kind: &str,
    namespaces: &[String],
) -> Vec<DynamicObject> {
    let gvk = GroupVersionKind::gvk(group, version, kind);
    let ar = ApiResource::from_gvk(&gvk);
    let lp = ListParams::default().limit(GRAPH_LIST_PAGE_LIMIT);

    if namespaces.is_empty() {
        let api: Api<DynamicObject> = Api::all_with(client.clone(), &ar);
        tokio::time::timeout(Duration::from_secs(5), api.list(&lp))
            .await
            .ok()
            .and_then(|res| res.ok())
            .map(|l| l.items)
            .unwrap_or_default()
    } else {
        let mut out = Vec::new();
        for ns in namespaces {
            let api: Api<DynamicObject> = Api::namespaced_with(client.clone(), ns, &ar);
            if let Ok(Ok(list)) = tokio::time::timeout(Duration::from_secs(5), api.list(&lp)).await
            {
                out.extend(list.items);
            }
        }
        out
    }
}

fn estimate_pod_monthly_cost(pod: &Pod, cpu_hr: f64, mem_gib_hr: f64) -> Option<f64> {
    let spec = pod.spec.as_ref()?;
    let mut total_cpu_nanos: u64 = 0;
    let mut total_mem_bytes: u64 = 0;

    for c in &spec.containers {
        let res = c.resources.as_ref();
        let cpu_q = res
            .and_then(|r| r.requests.as_ref()?.get("cpu"))
            .or_else(|| res.and_then(|r| r.limits.as_ref()?.get("cpu")));
        let mem_q = res
            .and_then(|r| r.requests.as_ref()?.get("memory"))
            .or_else(|| res.and_then(|r| r.limits.as_ref()?.get("memory")));

        if let Some(q) = cpu_q {
            total_cpu_nanos = total_cpu_nanos.saturating_add(parse_cpu_to_nanocores(&q.0));
        }
        if let Some(q) = mem_q {
            total_mem_bytes = total_mem_bytes.saturating_add(parse_memory_to_bytes(&q.0));
        }
    }

    if total_cpu_nanos == 0 && total_mem_bytes == 0 {
        return None;
    }

    let vcpus = total_cpu_nanos as f64 / 1_000_000_000.0;
    let mem_gib = total_mem_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    Some(round_cents(
        (vcpus * cpu_hr + mem_gib * mem_gib_hr) * HOURS_PER_MONTH,
    ))
}

fn estimate_pvc_monthly_cost(pvc: &PersistentVolumeClaim) -> f64 {
    let qty = pvc
        .status
        .as_ref()
        .and_then(|s| s.capacity.as_ref()?.get("storage"))
        .or_else(|| {
            pvc.spec
                .as_ref()?
                .resources
                .as_ref()?
                .requests
                .as_ref()?
                .get("storage")
        });
    let bytes = qty.map(|q| parse_memory_to_bytes(&q.0)).unwrap_or(0);
    let gib = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    round_cents(gib * DEFAULT_PVC_GIB_MONTHLY_USD)
}

fn label_selector_matches_labels(
    selector: &LabelSelector,
    labels: &HashMap<String, String>,
) -> bool {
    if let Some(match_labels) = selector.match_labels.as_ref() {
        for (k, v) in match_labels {
            if labels.get(k) != Some(v) {
                return false;
            }
        }
    }
    if let Some(exprs) = selector.match_expressions.as_ref() {
        for expr in exprs {
            let val = labels.get(&expr.key);
            let values = expr.values.as_deref().unwrap_or_default();
            let ok = match expr.operator.as_str() {
                "In" => val.is_some_and(|v| values.contains(v)),
                "NotIn" => val.is_none_or(|v| !values.contains(v)),
                "Exists" => val.is_some(),
                "DoesNotExist" => val.is_none(),
                _ => false,
            };
            if !ok {
                return false;
            }
        }
    }
    true
}

fn extract_netpol_source_namespaces(np: &NetworkPolicy, current_ns: &str) -> Vec<String> {
    let mut out = Vec::new();
    let Some(rules) = np.spec.as_ref().and_then(|s| s.ingress.as_ref()) else {
        return out;
    };
    for rule in rules {
        let Some(peers) = rule.from.as_ref() else {
            continue;
        };
        for peer in peers {
            let Some(ns_sel) = peer.namespace_selector.as_ref() else {
                continue;
            };
            if let Some(ns_name) = ns_sel
                .match_labels
                .as_ref()
                .and_then(|m| m.get("kubernetes.io/metadata.name"))
            {
                if ns_name != current_ns && !out.contains(ns_name) {
                    out.push(ns_name.clone());
                }
            }
            if let Some(exprs) = ns_sel.match_expressions.as_ref() {
                for expr in exprs {
                    if expr.key == "kubernetes.io/metadata.name" && expr.operator == "In" {
                        for val in expr.values.as_deref().unwrap_or_default() {
                            if val != current_ns && !out.contains(val) {
                                out.push(val.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

const GRAPH_LIST_PAGE_LIMIT: u32 = 500;
const GRAPH_LIST_TIMEOUT: Duration = Duration::from_secs(20);

fn is_expired_continue(e: &kube::Error) -> bool {
    matches!(e, kube::Error::Api(resp) if resp.code == 410)
}

/// ExternalName Services across the cluster, per context. Listing every
/// Service on each diagram fetch is expensive on large clusters, and these
/// only feed the inbound cross-namespace edges, so a minute-old view is fine.
const EXTERNAL_SVC_TTL: Duration = Duration::from_secs(60);
static EXTERNAL_SVC_CACHE: Mutex<Option<(String, Instant, Vec<Service>)>> = Mutex::new(None);

async fn list_paginated<K>(api: &Api<K>, label: &str) -> Result<Vec<K>, String>
where
    K: kube::Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
    <K as kube::Resource>::DynamicType: Default,
{
    let mut out = Vec::new();
    let mut continue_token: Option<String> = None;
    let mut restarted = false;
    loop {
        let mut lp = ListParams::default().limit(GRAPH_LIST_PAGE_LIMIT);
        if let Some(token) = &continue_token {
            lp = lp.continue_token(token);
        }
        let list = match tokio::time::timeout(GRAPH_LIST_TIMEOUT, api.list(&lp))
            .await
            .map_err(|_| format!("{label}: timed out after {}s", GRAPH_LIST_TIMEOUT.as_secs()))?
        {
            Ok(list) => list,
            // The continue token expired between pages (410 Gone): start over once.
            Err(e) if is_expired_continue(&e) && continue_token.is_some() && !restarted => {
                restarted = true;
                continue_token = None;
                out.clear();
                continue;
            }
            Err(e) => return Err(format!("{label}: {e}")),
        };
        continue_token = list.metadata.continue_.clone().filter(|t| !t.is_empty());
        out.extend(list.items);
        if continue_token.is_none() {
            break;
        }
    }
    Ok(out)
}

async fn list_metadata_paginated<K>(
    api: &Api<K>,
    label: &str,
) -> Result<Vec<PartialObjectMeta<K>>, String>
where
    K: kube::Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
    <K as kube::Resource>::DynamicType: Default,
{
    let mut out = Vec::new();
    let mut continue_token: Option<String> = None;
    let mut restarted = false;
    loop {
        let mut lp = ListParams::default().limit(GRAPH_LIST_PAGE_LIMIT);
        if let Some(token) = &continue_token {
            lp = lp.continue_token(token);
        }
        let list = match tokio::time::timeout(GRAPH_LIST_TIMEOUT, api.list_metadata(&lp))
            .await
            .map_err(|_| format!("{label}: timed out after {}s", GRAPH_LIST_TIMEOUT.as_secs()))?
        {
            Ok(list) => list,
            // The continue token expired between pages (410 Gone): start over once.
            Err(e) if is_expired_continue(&e) && continue_token.is_some() && !restarted => {
                restarted = true;
                continue_token = None;
                out.clear();
                continue;
            }
            Err(e) => return Err(format!("{label}: {e}")),
        };
        continue_token = list.metadata.continue_.clone().filter(|t| !t.is_empty());
        out.extend(list.items);
        if continue_token.is_none() {
            break;
        }
    }
    Ok(out)
}

/// List a namespaced resource either cluster-wide or per selected namespace.
/// Returns `(items, errors)` so multiple resource types can be fetched concurrently.
async fn list_scoped<K>(
    client: &kube::Client,
    namespaces: &[String],
    label: &str,
) -> (Vec<K>, Vec<String>)
where
    K: kube::Resource<Scope = k8s_openapi::NamespaceResourceScope>
        + Clone
        + serde::de::DeserializeOwned
        + std::fmt::Debug,
    <K as kube::Resource>::DynamicType: Default,
{
    let mut errors = Vec::new();
    if namespaces.is_empty() {
        let api = Api::<K>::all(client.clone());
        match list_paginated(&api, label).await {
            Ok(items) => (items, errors),
            Err(e) => {
                errors.push(e);
                (Vec::new(), errors)
            }
        }
    } else {
        let mut out = Vec::new();
        for ns in namespaces {
            let api = Api::<K>::namespaced(client.clone(), ns);
            match list_paginated(&api, &format!("{label} ({ns})")).await {
                Ok(items) => out.extend(items),
                Err(e) => errors.push(e),
            }
        }
        (out, errors)
    }
}

/// List only ObjectMeta (`PartialObjectMeta`) for a namespaced resource,
/// avoiding downloading/deserializing large `spec`/`status` payloads.
async fn list_metadata_scoped<K>(
    client: &kube::Client,
    namespaces: &[String],
    label: &str,
) -> (Vec<PartialObjectMeta<K>>, Vec<String>)
where
    K: kube::Resource<Scope = k8s_openapi::NamespaceResourceScope>
        + Clone
        + serde::de::DeserializeOwned
        + std::fmt::Debug,
    <K as kube::Resource>::DynamicType: Default,
{
    let mut errors = Vec::new();
    if namespaces.is_empty() {
        let api = Api::<K>::all(client.clone());
        match list_metadata_paginated(&api, label).await {
            Ok(items) => (items, errors),
            Err(e) => {
                errors.push(e);
                (Vec::new(), errors)
            }
        }
    } else {
        let mut out = Vec::new();
        for ns in namespaces {
            let api = Api::<K>::namespaced(client.clone(), ns);
            match list_metadata_paginated(&api, &format!("{label} ({ns})")).await {
                Ok(items) => out.extend(items),
                Err(e) => errors.push(e),
            }
        }
        (out, errors)
    }
}

/// Pure graph assembly helper for resource diagram & tracing (test convenience wrapper).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn build_resource_graph(
    namespaces_list: Vec<PartialObjectMeta<Namespace>>,
    deployments: Vec<Deployment>,
    replicasets: Vec<PartialObjectMeta<ReplicaSet>>,
    pods: Vec<Pod>,
    services: Vec<Service>,
    ingresses: Vec<Ingress>,
    network_policies: Vec<NetworkPolicy>,
    cluster_external_services: Vec<Service>,
    filter_namespaces: &[String],
    errors: Vec<String>,
) -> GraphData {
    build_resource_graph_with_extras(
        namespaces_list,
        deployments,
        replicasets,
        pods,
        services,
        ingresses,
        network_policies,
        cluster_external_services,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        filter_namespaces,
        errors,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_resource_graph_with_extras(
    namespaces_list: Vec<PartialObjectMeta<Namespace>>,
    deployments: Vec<Deployment>,
    replicasets: Vec<PartialObjectMeta<ReplicaSet>>,
    pods: Vec<Pod>,
    services: Vec<Service>,
    ingresses: Vec<Ingress>,
    network_policies: Vec<NetworkPolicy>,
    cluster_external_services: Vec<Service>,
    cluster_nodes: Vec<Node>,
    pvcs: Vec<PersistentVolumeClaim>,
    gateways: Vec<DynamicObject>,
    http_routes: Vec<DynamicObject>,
    extra_workloads: Vec<WorkloadInput>,
    config_maps: Vec<ConfigMap>,
    filter_namespaces: &[String],
    errors: Vec<String>,
) -> GraphData {
    let config_maps = index_config_maps(config_maps);
    let mut nodes: Vec<GraphNode> = Vec::new();
    let mut edges: Vec<GraphEdge> = Vec::new();
    let mut seen_edges: HashSet<String> = HashSet::new();
    let (cpu_hr, mem_gib_hr) = infer_node_pricing(&cluster_nodes);
    let mut ns_cost: HashMap<String, f64> = HashMap::new();
    let mut deploy_cost: HashMap<String, f64> = HashMap::new();
    let mut total_cost: f64 = 0.0;
    let mut cloud_nodes: HashMap<String, GraphNode> = HashMap::new();

    // When a single namespace is selected (normal tracing view), omit the outer
    // Namespace wrapper box so Ingress -> Service -> Workload -> Pod flows cleanly.
    let single_namespace_mode = filter_namespaces.len() == 1;
    let filter_ns = !filter_namespaces.is_empty();
    let ns_set: HashSet<&str> = filter_namespaces.iter().map(|s| s.as_str()).collect();
    let known_namespaces: HashSet<String> = namespaces_list
        .iter()
        .map(|n| n.name_any())
        .chain(filter_namespaces.iter().cloned())
        .collect();
    let loaded_namespaces: HashSet<String> = if filter_namespaces.is_empty() {
        known_namespaces.clone()
    } else {
        filter_namespaces.iter().cloned().collect()
    };

    let mut ns_child_count: HashMap<String, usize> = HashMap::new();
    let mut deploy_child_count: HashMap<String, usize> = HashMap::new();

    // 1. Namespace group nodes (only in multi-namespace / cluster-wide mode)
    if !single_namespace_mode {
        let mut created_ns: HashSet<String> = HashSet::new();
        for ns in namespaces_list {
            let name = ns.name_any();
            if filter_ns && !ns_set.contains(name.as_str()) {
                continue;
            }
            if !created_ns.insert(name.clone()) {
                continue;
            }
            let uid = ns.metadata.uid.clone().unwrap_or_default();
            let id = format!("ns-{}", name);
            ns_child_count.insert(id.clone(), 0);

            nodes.push(GraphNode {
                id,
                uid,
                name,
                namespace: None,
                node_type: NodeType::Namespace,
                status: NodeStatus::Healthy,
                labels: HashMap::new(),
                parent_id: None,
                ready_status: None,
                replicas: None,
                subtitle: None,
                is_group: true,
                child_count: None,
                estimated_monthly_cost: None,
                cloud_provider: None,
                cloud_service_kind: None,
            });
        }
        // Guarantee a Namespace group node exists for every requested namespace
        // even when cluster-wide Namespace listing is forbidden (RBAC) or omitted.
        for name in filter_namespaces {
            if !created_ns.insert(name.clone()) {
                continue;
            }
            let id = format!("ns-{}", name);
            ns_child_count.insert(id.clone(), 0);

            nodes.push(GraphNode {
                id: id.clone(),
                uid: id,
                name: name.clone(),
                namespace: None,
                node_type: NodeType::Namespace,
                status: NodeStatus::Healthy,
                labels: HashMap::new(),
                parent_id: None,
                ready_status: None,
                replicas: None,
                subtitle: None,
                is_group: true,
                child_count: None,
                estimated_monthly_cost: None,
                cloud_provider: None,
                cloud_service_kind: None,
            });
        }
    }

    let top_level_parent = |ns: &str, counts: &mut HashMap<String, usize>| -> Option<String> {
        if single_namespace_mode {
            None
        } else {
            let ns_id = format!("ns-{}", ns);
            *counts.entry(ns_id.clone()).or_insert(0) += 1;
            Some(ns_id)
        }
    };

    // 2. Deployments (group nodes containing pods)
    struct DeployRef {
        id: String,
        ns: String,
        template_labels: HashMap<String, String>,
        template_spec: Option<PodSpec>,
        has_pods: bool,
    }
    let mut deploy_refs: Vec<DeployRef> = Vec::with_capacity(deployments.len());

    for deployment in deployments {
        let ns = deployment.namespace().unwrap_or_default();
        let name = deployment.name_any();
        let uid = deployment.metadata.uid.clone().unwrap_or_default();
        let id = format!("deploy-{}-{}", ns, name);

        let status = get_deployment_status(&deployment);
        let ready = deployment
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or(0);
        let desired = deployment
            .spec
            .as_ref()
            .and_then(|s| s.replicas)
            .unwrap_or(0);
        let template_labels = deployment
            .spec
            .as_ref()
            .and_then(|s| s.template.metadata.as_ref())
            .map(|m| btree_to_hashmap(m.labels.clone()))
            .unwrap_or_default();
        let template_spec = deployment
            .spec
            .as_ref()
            .and_then(|s| s.template.spec.clone());

        deploy_child_count.insert(id.clone(), 0);
        deploy_refs.push(DeployRef {
            id: id.clone(),
            ns: ns.clone(),
            template_labels,
            template_spec,
            has_pods: false,
        });
        let parent_id = top_level_parent(&ns, &mut ns_child_count);

        nodes.push(GraphNode {
            id,
            uid,
            name,
            namespace: Some(ns),
            node_type: NodeType::Deployment,
            status,
            labels: HashMap::new(),
            parent_id,
            ready_status: None,
            replicas: Some(format!("{}/{}", ready, desired)),
            subtitle: None,
            is_group: true,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: None,
            cloud_service_kind: None,
        });
    }

    // 2b. Argo Rollouts / StatefulSets, drawn like Deployments so Services and
    // calls still connect when a namespace has no Deployments at all.
    for wl in extra_workloads {
        let id = format!("{}-{}-{}", wl.id_prefix, wl.ns, wl.name);
        if deploy_child_count.contains_key(&id) {
            continue;
        }
        deploy_child_count.insert(id.clone(), 0);
        let parent_id = top_level_parent(&wl.ns, &mut ns_child_count);
        nodes.push(GraphNode {
            id: id.clone(),
            uid: wl.uid,
            name: wl.name,
            namespace: Some(wl.ns.clone()),
            node_type: NodeType::Deployment,
            status: workload_status(wl.ready, wl.desired),
            labels: HashMap::new(),
            parent_id,
            ready_status: None,
            replicas: Some(format!("{}/{}", wl.ready, wl.desired)),
            subtitle: Some(wl.kind.to_string()),
            is_group: true,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: None,
            cloud_service_kind: None,
        });
        deploy_refs.push(DeployRef {
            id,
            ns: wl.ns,
            template_labels: wl.template_labels,
            template_spec: wl.template_spec,
            has_pods: false,
        });
    }

    // 3. ReplicaSet -> Deployment / Rollout mapping via ownerReferences
    let mut rs_to_deploy: HashMap<String, String> = HashMap::new();
    for rs in replicasets {
        let ns = rs.namespace().unwrap_or_default();
        let Some(uid) = rs.metadata.uid.clone() else {
            continue;
        };
        if let Some(owner) = rs
            .metadata
            .owner_references
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|o| o.kind == "Deployment" || o.kind == "Rollout")
        {
            let prefix = if owner.kind == "Rollout" {
                "rollout"
            } else {
                "deploy"
            };
            rs_to_deploy.insert(uid, format!("{}-{}-{}", prefix, ns, owner.name));
        }
    }

    // 4. Pods (leaf nodes inside deployments or top-level)
    // Keep pod metadata (id, ns, status, labels, cross-ns DNS refs) for tracing.
    struct PodRef {
        id: String,
        ns: String,
        status: NodeStatus,
        labels: HashMap<String, String>,
        cross_ns_refs: Vec<(String, String)>,
        spec: Option<PodSpec>,
    }
    let mut pod_refs: Vec<PodRef> = Vec::with_capacity(pods.len());

    for pod in pods {
        let ns = pod.namespace().unwrap_or_default();
        let name = pod.name_any();
        let uid = pod.metadata.uid.clone().unwrap_or_default();
        let id = format!("pod-{}-{}", ns, name);

        let status = get_pod_status(&pod);
        let labels = btree_to_hashmap(pod.metadata.labels.clone());
        let cross_ns_refs = extract_pod_cross_ns_refs(&pod, &ns, &known_namespaces);
        let cloud_refs = extract_cloud_services_from_pod_spec(pod.spec.as_ref(), &ns, &config_maps);
        let pod_cost = estimate_pod_monthly_cost(&pod, cpu_hr, mem_gib_hr);
        let pod_spec = pod.spec.clone();

        let container_statuses = pod
            .status
            .as_ref()
            .and_then(|s| s.container_statuses.as_ref());
        let ready_status = container_statuses.map(|statuses| {
            let ready = statuses.iter().filter(|cs| cs.ready).count();
            format!("{}/{}", ready, statuses.len())
        });

        let owners = pod.metadata.owner_references.as_deref().unwrap_or_default();
        let parent_deployment_id = owners
            .iter()
            .find(|o| o.kind == "ReplicaSet")
            .and_then(|o| rs_to_deploy.get(&o.uid).cloned())
            .or_else(|| {
                owners
                    .iter()
                    .find(|o| o.kind == "StatefulSet")
                    .map(|o| format!("sts-{}-{}", ns, o.name))
            })
            .filter(|deploy_id| deploy_child_count.contains_key(deploy_id));

        if let Some(deploy_id) = &parent_deployment_id {
            *deploy_child_count.entry(deploy_id.clone()).or_insert(0) += 1;
            if let Some(dr) = deploy_refs.iter_mut().find(|d| d.id == *deploy_id) {
                dr.has_pods = true;
            }
            if let Some(c) = pod_cost {
                *deploy_cost.entry(deploy_id.clone()).or_insert(0.0) += c;
            }
        }
        if let Some(c) = pod_cost {
            *ns_cost.entry(format!("ns-{}", ns)).or_insert(0.0) += c;
            total_cost += c;
        }

        for cloud_ref in &cloud_refs {
            attach_cloud_service_edge(
                &mut cloud_nodes,
                &mut edges,
                &mut seen_edges,
                &id,
                cloud_ref,
            );
        }

        let parent_id = if let Some(deploy_id) = parent_deployment_id {
            Some(deploy_id)
        } else {
            top_level_parent(&ns, &mut ns_child_count)
        };

        pod_refs.push(PodRef {
            id: id.clone(),
            ns: ns.clone(),
            status: status.clone(),
            labels,
            cross_ns_refs,
            spec: pod_spec,
        });

        nodes.push(GraphNode {
            id,
            uid,
            name,
            namespace: Some(ns),
            node_type: NodeType::Pod,
            status,
            labels: HashMap::new(),
            parent_id,
            ready_status,
            replicas: None,
            subtitle: None,
            is_group: false,
            child_count: None,
            estimated_monthly_cost: pod_cost,
            cloud_provider: None,
            cloud_service_kind: None,
        });
    }

    // 4b. Scaled-to-zero workloads (no Pods): cloud targets from the pod template
    for deploy_ref in deploy_refs.iter().filter(|d| !d.has_pods) {
        let cloud_refs = extract_cloud_services_from_pod_spec(
            deploy_ref.template_spec.as_ref(),
            &deploy_ref.ns,
            &config_maps,
        );
        for cloud_ref in &cloud_refs {
            attach_cloud_service_edge(
                &mut cloud_nodes,
                &mut edges,
                &mut seen_edges,
                &deploy_ref.id,
                cloud_ref,
            );
        }
    }

    // 5. Services + Service -> Pod edges (via spec.selector matching Pod labels)
    let mut existing_services: HashSet<(String, String)> = HashSet::new();
    let mut service_pods: HashMap<String, HashSet<String>> = HashMap::new();
    let mut service_deploys: HashMap<String, HashSet<String>> = HashMap::new();
    let mut service_external_targets: Vec<(String, String, String, String)> = Vec::new();
    let mut service_by_key: HashMap<(String, String), Service> = HashMap::new();
    for service in services {
        let ns = service.namespace().unwrap_or_default();
        let name = service.name_any();
        let uid = service.metadata.uid.clone().unwrap_or_default();
        let id = format!("svc-{}-{}", ns, name);
        existing_services.insert((ns.clone(), name.clone()));
        service_by_key.insert((ns.clone(), name.clone()), service.clone());

        let mut matched_statuses: Vec<&NodeStatus> = Vec::new();
        for pod_ref in &pod_refs {
            if pod_ref.ns == ns && service_matches_pod(&service, &pod_ref.labels) {
                matched_statuses.push(&pod_ref.status);
                service_pods
                    .entry(id.clone())
                    .or_default()
                    .insert(pod_ref.id.clone());
                let edge_id = format!("edge-{}-to-{}", id, pod_ref.id);
                if seen_edges.insert(edge_id.clone()) {
                    edges.push(GraphEdge {
                        id: edge_id,
                        source: id.clone(),
                        target: pod_ref.id.clone(),
                        edge_type: EdgeType::Selects,
                        label: Some("selects".to_string()),
                    });
                }
            }
        }

        // Fallback: connect Service -> Deployment via template labels when the
        // Deployment has no Pods (0/0) or the Service matched no Pods at all.
        {
            let no_pod_match = matched_statuses.is_empty();
            for deploy_ref in &deploy_refs {
                if deploy_ref.ns == ns
                    && (no_pod_match || !deploy_ref.has_pods)
                    && service_matches_pod(&service, &deploy_ref.template_labels)
                {
                    service_deploys
                        .entry(id.clone())
                        .or_default()
                        .insert(deploy_ref.id.clone());
                    let edge_id = format!("edge-{}-to-{}", id, deploy_ref.id);
                    if seen_edges.insert(edge_id.clone()) {
                        edges.push(GraphEdge {
                            id: edge_id,
                            source: id.clone(),
                            target: deploy_ref.id.clone(),
                            edge_type: EdgeType::Selects,
                            label: Some("0 pods".to_string()),
                        });
                    }
                }
            }
        }

        let mut svc_cost: Option<f64> = None;
        if let Some(spec) = service.spec.as_ref() {
            if spec.type_.as_deref() == Some("LoadBalancer") {
                svc_cost = Some(DEFAULT_LOAD_BALANCER_MONTHLY_USD);
                *ns_cost.entry(format!("ns-{}", ns)).or_insert(0.0) +=
                    DEFAULT_LOAD_BALANCER_MONTHLY_USD;
                total_cost += DEFAULT_LOAD_BALANCER_MONTHLY_USD;

                if let Some(lb_ingresses) = service
                    .status
                    .as_ref()
                    .and_then(|st| st.load_balancer.as_ref())
                    .and_then(|lb| lb.ingress.as_ref())
                {
                    let svc_hint = service
                        .metadata
                        .annotations
                        .as_ref()
                        .and_then(|a| a.get("service.beta.kubernetes.io/aws-load-balancer-type"))
                        .map(String::as_str);
                    for lb_ing in lb_ingresses {
                        if let Some(addr) = lb_ing.hostname.as_deref().or(lb_ing.ip.as_deref()) {
                            attach_external_lb_edge(
                                &mut cloud_nodes,
                                &mut edges,
                                &mut seen_edges,
                                addr,
                                svc_hint,
                                &id,
                                Some("LB"),
                            );
                        }
                    }
                }
            }
            if spec.type_.as_deref() == Some("ExternalName") {
                if let Some(ext_name) = spec.external_name.as_deref() {
                    for (target_svc, target_ns) in
                        extract_cross_ns_dns_refs(ext_name, &ns, true, &known_namespaces)
                    {
                        service_external_targets.push((
                            id.clone(),
                            ns.clone(),
                            target_svc,
                            target_ns,
                        ));
                    }
                    for cloud_ref in extract_cloud_services_from_text(ext_name) {
                        let cloud_id = format!(
                            "cloud-{}-{}-{}",
                            cloud_ref.provider,
                            sanitize_id_part(cloud_ref.kind),
                            sanitize_id_part(&cloud_ref.name)
                        );
                        cloud_nodes
                            .entry(cloud_id.clone())
                            .or_insert_with(|| GraphNode {
                                id: cloud_id.clone(),
                                uid: cloud_id.clone(),
                                name: cloud_ref.name.clone(),
                                namespace: None,
                                node_type: NodeType::CloudService,
                                status: NodeStatus::Healthy,
                                labels: HashMap::new(),
                                parent_id: None,
                                ready_status: None,
                                replicas: None,
                                subtitle: Some(cloud_ref.subtitle.clone()),
                                is_group: false,
                                child_count: None,
                                estimated_monthly_cost: None,
                                cloud_provider: Some(cloud_ref.provider.to_string()),
                                cloud_service_kind: Some(cloud_ref.kind.to_string()),
                            });
                        let edge_id = format!("edge-{}-to-{}", id, cloud_id);
                        if seen_edges.insert(edge_id.clone()) {
                            edges.push(GraphEdge {
                                id: edge_id,
                                source: id.clone(),
                                target: cloud_id,
                                edge_type: EdgeType::ConnectsTo,
                                label: Some(cloud_ref.kind.to_string()),
                            });
                        }
                    }
                }
            }
        }

        let status = get_service_status(&service, &matched_statuses);
        let subtitle = format_service_subtitle(&service);
        let ready_status = if matched_statuses.is_empty() {
            None
        } else {
            Some(format!("{} pods", matched_statuses.len()))
        };
        let parent_id = top_level_parent(&ns, &mut ns_child_count);

        nodes.push(GraphNode {
            id,
            uid,
            name,
            namespace: Some(ns),
            node_type: NodeType::Service,
            status,
            labels: HashMap::new(),
            parent_id,
            ready_status,
            replicas: None,
            subtitle,
            is_group: false,
            child_count: None,
            estimated_monthly_cost: svc_cost,
            cloud_provider: None,
            cloud_service_kind: None,
        });
    }

    // 6. Ingresses + Ingress -> Service edges (via spec.rules / defaultBackend)
    for ingress in ingresses {
        let ns = ingress.namespace().unwrap_or_default();
        let name = ingress.name_any();
        let uid = ingress.metadata.uid.clone().unwrap_or_default();
        let id = format!("ing-{}-{}", ns, name);

        let service_refs = extract_ingress_service_refs(&ingress);
        let backend_names: Vec<String> = service_refs.keys().cloned().collect();
        let status = get_ingress_status(&backend_names, &existing_services, &ns);
        let subtitle = extract_ingress_hosts(&ingress);
        let ready_status = if backend_names.is_empty() {
            None
        } else {
            Some(format!("{} svc", backend_names.len()))
        };

        for (svc_name, paths) in service_refs {
            if existing_services.contains(&(ns.clone(), svc_name.clone())) {
                let target_id = format!("svc-{}-{}", ns, svc_name);
                let label = if paths.is_empty() {
                    "routes".to_string()
                } else {
                    paths.into_iter().take(2).collect::<Vec<_>>().join(", ")
                };
                edges.push(GraphEdge {
                    id: format!("edge-{}-to-{}", id, target_id),
                    source: id.clone(),
                    target: target_id,
                    edge_type: EdgeType::Routes,
                    label: Some(label),
                });
            }
        }

        let parent_id = top_level_parent(&ns, &mut ns_child_count);

        if let Some(lb_ingresses) = ingress
            .status
            .as_ref()
            .and_then(|st| st.load_balancer.as_ref())
            .and_then(|lb| lb.ingress.as_ref())
        {
            let class_hint = ingress
                .spec
                .as_ref()
                .and_then(|s| s.ingress_class_name.as_deref())
                .or_else(|| {
                    ingress
                        .metadata
                        .annotations
                        .as_ref()
                        .and_then(|a| a.get("kubernetes.io/ingress.class").map(String::as_str))
                });
            for lb_ing in lb_ingresses {
                if let Some(addr) = lb_ing.hostname.as_deref().or(lb_ing.ip.as_deref()) {
                    attach_external_lb_edge(
                        &mut cloud_nodes,
                        &mut edges,
                        &mut seen_edges,
                        addr,
                        class_hint,
                        &id,
                        Some("ingress"),
                    );
                }
            }
        }

        nodes.push(GraphNode {
            id,
            uid,
            name,
            namespace: Some(ns),
            node_type: NodeType::Ingress,
            status,
            labels: HashMap::new(),
            parent_id,
            ready_status,
            replicas: None,
            subtitle,
            is_group: false,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: None,
            cloud_service_kind: None,
        });
    }

    // 6b. Gateway API (Gateway + HTTPRoute -> Service)
    let mut existing_gateways: HashSet<(String, String)> = HashSet::new();
    for gw in gateways {
        let ns = gw.namespace().unwrap_or_default();
        let name = gw.name_any();
        let uid = gw.metadata.uid.clone().unwrap_or_default();
        let id = format!("gw-{}-{}", ns, name);
        existing_gateways.insert((ns.clone(), name.clone()));

        let class_name = gw
            .data
            .get("spec")
            .and_then(|s| s.get("gatewayClassName"))
            .and_then(|v| v.as_str())
            .map(str::to_string);

        let addresses: Vec<String> = gw
            .data
            .get("status")
            .and_then(|st| st.get("addresses"))
            .and_then(|a| a.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        item.get("value")
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                    })
                    .collect()
            })
            .unwrap_or_default();

        for addr in &addresses {
            attach_external_lb_edge(
                &mut cloud_nodes,
                &mut edges,
                &mut seen_edges,
                addr,
                class_name.as_deref(),
                &id,
                Some("gateway"),
            );
        }

        let is_accepted = gw
            .data
            .get("status")
            .and_then(|st| st.get("conditions"))
            .and_then(|c| c.as_array())
            .map(|arr| {
                arr.iter().any(|cond| {
                    matches!(
                        cond.get("type").and_then(|v| v.as_str()),
                        Some("Programmed" | "Accepted" | "Ready")
                    ) && cond.get("status").and_then(|v| v.as_str()) == Some("True")
                })
            })
            .unwrap_or(false);

        let status = if !addresses.is_empty() || is_accepted {
            NodeStatus::Healthy
        } else {
            NodeStatus::Warning
        };
        let subtitle = class_name.map(|c| format!("class: {}", c));
        let parent_id = top_level_parent(&ns, &mut ns_child_count);

        nodes.push(GraphNode {
            id,
            uid,
            name,
            namespace: Some(ns),
            node_type: NodeType::Gateway,
            status,
            labels: HashMap::new(),
            parent_id,
            ready_status: None,
            replicas: None,
            subtitle,
            is_group: false,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: None,
            cloud_service_kind: None,
        });
    }

    for route in http_routes {
        let route_ns = route.namespace().unwrap_or_default();
        let route_name = route.name_any();
        let Some(spec) = route.data.get("spec") else {
            continue;
        };

        let parent_gw_ids: Vec<String> = spec
            .get("parentRefs")
            .and_then(|p| p.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|p| {
                        let gw_name = p.get("name").and_then(|v| v.as_str())?;
                        let gw_ns = p
                            .get("namespace")
                            .and_then(|v| v.as_str())
                            .unwrap_or(&route_ns);
                        existing_gateways
                            .contains(&(gw_ns.to_string(), gw_name.to_string()))
                            .then(|| format!("gw-{}-{}", gw_ns, gw_name))
                    })
                    .collect()
            })
            .unwrap_or_default();

        if parent_gw_ids.is_empty() {
            continue;
        }

        let target_svc_ids: Vec<String> = spec
            .get("rules")
            .and_then(|r| r.as_array())
            .map(|rules| {
                rules
                    .iter()
                    .flat_map(|rule| {
                        rule.get("backendRefs")
                            .and_then(|b| b.as_array())
                            .into_iter()
                            .flatten()
                    })
                    .filter_map(|b| {
                        let svc_name = b.get("name").and_then(|v| v.as_str())?;
                        let svc_ns = b
                            .get("namespace")
                            .and_then(|v| v.as_str())
                            .unwrap_or(&route_ns);
                        existing_services
                            .contains(&(svc_ns.to_string(), svc_name.to_string()))
                            .then(|| format!("svc-{}-{}", svc_ns, svc_name))
                    })
                    .collect()
            })
            .unwrap_or_default();

        for gw_id in &parent_gw_ids {
            for svc_id in &target_svc_ids {
                let edge_id = format!("edge-{}-to-{}", gw_id, svc_id);
                if seen_edges.insert(edge_id.clone()) {
                    edges.push(GraphEdge {
                        id: edge_id,
                        source: gw_id.clone(),
                        target: svc_id.clone(),
                        edge_type: EdgeType::Routes,
                        label: Some(route_name.clone()),
                    });
                }
            }
        }
    }

    // 7. Cross-namespace connections (outbound + inbound)
    let mut external_nodes: HashMap<String, GraphNode> = HashMap::new();
    let resolve_cross_ns_target = |target_ns: &str,
                                   target_svc: &str,
                                   external_nodes: &mut HashMap<String, GraphNode>|
     -> Option<String> {
        if loaded_namespaces.contains(target_ns) {
            existing_services
                .contains(&(target_ns.to_string(), target_svc.to_string()))
                .then(|| format!("svc-{}-{}", target_ns, target_svc))
        } else {
            let ext_id = format!("ext-{}-{}", target_ns, target_svc);
            external_nodes
                .entry(ext_id.clone())
                .or_insert_with(|| GraphNode {
                    id: ext_id.clone(),
                    uid: ext_id.clone(),
                    name: target_svc.to_string(),
                    namespace: Some(target_ns.to_string()),
                    node_type: NodeType::External,
                    status: NodeStatus::Unknown,
                    labels: HashMap::new(),
                    parent_id: None,
                    ready_status: None,
                    replicas: None,
                    subtitle: Some(format!("ns: {}", target_ns)),
                    is_group: false,
                    child_count: None,
                    estimated_monthly_cost: None,
                    cloud_provider: None,
                    cloud_service_kind: None,
                });
            Some(ext_id)
        }
    };

    // 7a. Outbound from ExternalName Services
    for (source_id, _src_ns, target_svc, target_ns) in service_external_targets {
        if let Some(target_id) =
            resolve_cross_ns_target(&target_ns, &target_svc, &mut external_nodes)
        {
            let edge_id = format!("edge-{}-to-{}", source_id, target_id);
            if seen_edges.insert(edge_id.clone()) {
                edges.push(GraphEdge {
                    id: edge_id,
                    source: source_id,
                    target: target_id,
                    edge_type: EdgeType::CrossNamespace,
                    label: Some(format!("→ {}", target_ns)),
                });
            }
        }
    }

    // 7b. Outbound from Pod env/args DNS references
    for pod_ref in &pod_refs {
        for (target_svc, target_ns) in &pod_ref.cross_ns_refs {
            if let Some(target_id) =
                resolve_cross_ns_target(target_ns, target_svc, &mut external_nodes)
            {
                let edge_id = format!("edge-{}-to-{}", pod_ref.id, target_id);
                if seen_edges.insert(edge_id.clone()) {
                    edges.push(GraphEdge {
                        id: edge_id,
                        source: pod_ref.id.clone(),
                        target: target_id,
                        edge_type: EdgeType::CrossNamespace,
                        label: Some(format!("→ {}", target_ns)),
                    });
                }
            }
        }
    }

    // 7c. Inbound from external namespaces' ExternalName Services
    for ext_svc in cluster_external_services {
        let src_ns = ext_svc.namespace().unwrap_or_default();
        if loaded_namespaces.contains(&src_ns) {
            continue;
        }
        let Some(spec) = ext_svc.spec.as_ref() else {
            continue;
        };
        if spec.type_.as_deref() != Some("ExternalName") {
            continue;
        }
        let Some(ext_target) = spec.external_name.as_deref() else {
            continue;
        };
        let src_name = ext_svc.name_any();
        for (target_svc, target_ns) in
            extract_cross_ns_dns_refs(ext_target, &src_ns, true, &known_namespaces)
        {
            if loaded_namespaces.contains(&target_ns)
                && existing_services.contains(&(target_ns.clone(), target_svc.clone()))
            {
                let ext_id = format!("ext-{}-{}", src_ns, src_name);
                external_nodes
                    .entry(ext_id.clone())
                    .or_insert_with(|| GraphNode {
                        id: ext_id.clone(),
                        uid: ext_id.clone(),
                        name: src_name.clone(),
                        namespace: Some(src_ns.clone()),
                        node_type: NodeType::External,
                        status: NodeStatus::Unknown,
                        labels: HashMap::new(),
                        parent_id: None,
                        ready_status: None,
                        replicas: None,
                        subtitle: Some(format!("ns: {}", src_ns)),
                        is_group: false,
                        child_count: None,
                        estimated_monthly_cost: None,
                        cloud_provider: None,
                        cloud_service_kind: None,
                    });
                let target_id = format!("svc-{}-{}", target_ns, target_svc);
                let edge_id = format!("edge-{}-to-{}", ext_id, target_id);
                if seen_edges.insert(edge_id.clone()) {
                    edges.push(GraphEdge {
                        id: edge_id,
                        source: ext_id,
                        target: target_id,
                        edge_type: EdgeType::CrossNamespace,
                        label: Some(format!("from {}", src_ns)),
                    });
                }
            }
        }
    }

    // 7e. Same-namespace Workload (Pod or 0/0 Deployment) -> Service edges (from env/args)
    let mut services_by_ns: HashMap<String, HashSet<String>> = HashMap::new();
    for (ns, svc_name) in &existing_services {
        services_by_ns
            .entry(ns.clone())
            .or_default()
            .insert(svc_name.to_ascii_lowercase());
    }

    // A workload that mentions its own Service (e.g. APP_URL) is not a call.
    let selects_self = |ns: &str, svc: &str, labels: &HashMap<String, String>| {
        service_by_key
            .get(&(ns.to_string(), svc.to_string()))
            .is_some_and(|s| service_matches_pod(s, labels))
    };

    for pod_ref in &pod_refs {
        if let Some(svcs_in_ns) = services_by_ns.get(&pod_ref.ns) {
            for target_svc in extract_same_ns_service_refs_from_pod_spec(
                pod_ref.spec.as_ref(),
                &pod_ref.ns,
                svcs_in_ns,
                &config_maps,
            ) {
                if selects_self(&pod_ref.ns, &target_svc, &pod_ref.labels) {
                    continue;
                }
                let target_id = format!("svc-{}-{}", pod_ref.ns, target_svc);
                if existing_services.contains(&(pod_ref.ns.clone(), target_svc)) {
                    let edge_id = format!("edge-{}-to-{}", pod_ref.id, target_id);
                    if seen_edges.insert(edge_id.clone()) {
                        edges.push(GraphEdge {
                            id: edge_id,
                            source: pod_ref.id.clone(),
                            target: target_id,
                            edge_type: EdgeType::ConnectsTo,
                            label: Some("calls".to_string()),
                        });
                    }
                }
            }
        }
    }

    for deploy_ref in &deploy_refs {
        if deploy_ref.has_pods {
            continue;
        }
        if let Some(svcs_in_ns) = services_by_ns.get(&deploy_ref.ns) {
            for target_svc in extract_same_ns_service_refs_from_pod_spec(
                deploy_ref.template_spec.as_ref(),
                &deploy_ref.ns,
                svcs_in_ns,
                &config_maps,
            ) {
                if selects_self(&deploy_ref.ns, &target_svc, &deploy_ref.template_labels) {
                    continue;
                }
                let target_id = format!("svc-{}-{}", deploy_ref.ns, target_svc);
                if existing_services.contains(&(deploy_ref.ns.clone(), target_svc)) {
                    let edge_id = format!("edge-{}-to-{}", deploy_ref.id, target_id);
                    if seen_edges.insert(edge_id.clone()) {
                        edges.push(GraphEdge {
                            id: edge_id,
                            source: deploy_ref.id.clone(),
                            target: target_id,
                            edge_type: EdgeType::ConnectsTo,
                            label: Some("calls".to_string()),
                        });
                    }
                }
            }
        }
    }

    // 7f. Same-namespace NetworkPolicy egress rules (Workload -> target Service / Workload)
    for np in &network_policies {
        let ns = np.namespace().unwrap_or_default();
        let Some(spec) = np.spec.as_ref() else {
            continue;
        };
        let Some(egress_rules) = spec.egress.as_ref() else {
            continue;
        };
        let src_selector = spec.pod_selector.as_ref();

        let src_pods: Vec<String> = pod_refs
            .iter()
            .filter(|p| {
                p.ns == ns
                    && src_selector.is_none_or(|sel| label_selector_matches_labels(sel, &p.labels))
            })
            .map(|p| p.id.clone())
            .collect();
        let src_ids: Vec<String> = if src_pods.is_empty() {
            deploy_refs
                .iter()
                .filter(|d| {
                    d.ns == ns
                        && !d.has_pods
                        && src_selector.is_none_or(|sel| {
                            label_selector_matches_labels(sel, &d.template_labels)
                        })
                })
                .map(|d| d.id.clone())
                .collect()
        } else {
            src_pods
        };
        if src_ids.is_empty() {
            continue;
        }

        for rule in egress_rules {
            let Some(peers) = rule.to.as_ref() else {
                continue;
            };
            for peer in peers {
                if peer.namespace_selector.is_some() {
                    continue;
                }
                let Some(target_sel) = peer.pod_selector.as_ref() else {
                    continue;
                };
                let dst_pod_ids: HashSet<String> = pod_refs
                    .iter()
                    .filter(|p| p.ns == ns && label_selector_matches_labels(target_sel, &p.labels))
                    .map(|p| p.id.clone())
                    .collect();
                let dst_deploy_ids: HashSet<String> = deploy_refs
                    .iter()
                    .filter(|d| {
                        d.ns == ns && label_selector_matches_labels(target_sel, &d.template_labels)
                    })
                    .map(|d| d.id.clone())
                    .collect();

                let mut targets: Vec<String> = service_pods
                    .iter()
                    .filter(|(_, pods)| pods.iter().any(|pid| dst_pod_ids.contains(pid)))
                    .map(|(svc_id, _)| svc_id.clone())
                    .collect();
                for (svc_id, deps) in &service_deploys {
                    if deps.iter().any(|did| dst_deploy_ids.contains(did))
                        && !targets.contains(svc_id)
                    {
                        targets.push(svc_id.clone());
                    }
                }
                if targets.is_empty() {
                    targets.extend(dst_deploy_ids);
                    targets.extend(dst_pod_ids);
                }

                for src_id in &src_ids {
                    for dst_id in &targets {
                        if src_id == dst_id {
                            continue;
                        }
                        let edge_id = format!("edge-{}-to-{}", src_id, dst_id);
                        if seen_edges.insert(edge_id.clone()) {
                            edges.push(GraphEdge {
                                id: edge_id,
                                source: src_id.clone(),
                                target: dst_id.clone(),
                                edge_type: EdgeType::ConnectsTo,
                                label: Some("policy".to_string()),
                            });
                        }
                    }
                }
            }
        }
    }

    // 7d. Inbound from NetworkPolicy namespaceSelector (when source namespace is not loaded)
    for np in &network_policies {
        let ns = np.namespace().unwrap_or_default();
        let source_namespaces = extract_netpol_source_namespaces(np, &ns);
        if source_namespaces.is_empty() {
            continue;
        }
        let pod_selector = np.spec.as_ref().and_then(|s| s.pod_selector.as_ref());
        let matching_pod_ids: HashSet<String> = pod_refs
            .iter()
            .filter(|p| {
                p.ns == ns
                    && pod_selector.is_none_or(|sel| label_selector_matches_labels(sel, &p.labels))
            })
            .map(|p| p.id.clone())
            .collect();
        if matching_pod_ids.is_empty() {
            continue;
        }

        // Prefer connecting to Services covering those pods to keep the diagram tidy
        let matching_svc_ids: Vec<String> = service_pods
            .iter()
            .filter(|(_, pods)| pods.iter().any(|pid| matching_pod_ids.contains(pid)))
            .map(|(svc_id, _)| svc_id.clone())
            .collect();
        let targets: Vec<String> = if matching_svc_ids.is_empty() {
            matching_pod_ids.into_iter().collect()
        } else {
            matching_svc_ids
        };

        for from_ns in source_namespaces {
            if loaded_namespaces.contains(&from_ns) {
                continue;
            }
            let ext_id = format!("ext-ns-{}", from_ns);
            external_nodes
                .entry(ext_id.clone())
                .or_insert_with(|| GraphNode {
                    id: ext_id.clone(),
                    uid: ext_id.clone(),
                    name: from_ns.clone(),
                    namespace: Some(from_ns.clone()),
                    node_type: NodeType::External,
                    status: NodeStatus::Unknown,
                    labels: HashMap::new(),
                    parent_id: None,
                    ready_status: None,
                    replicas: None,
                    subtitle: Some(format!("ns: {}", from_ns)),
                    is_group: false,
                    child_count: None,
                    estimated_monthly_cost: None,
                    cloud_provider: None,
                    cloud_service_kind: None,
                });
            for target_id in &targets {
                let edge_id = format!("edge-{}-to-{}", ext_id, target_id);
                if seen_edges.insert(edge_id.clone()) {
                    edges.push(GraphEdge {
                        id: edge_id,
                        source: ext_id.clone(),
                        target: target_id.clone(),
                        edge_type: EdgeType::CrossNamespace,
                        label: Some(format!("from {}", from_ns)),
                    });
                }
            }
        }
    }

    for pvc in pvcs {
        let ns = pvc.namespace().unwrap_or_default();
        let cost = estimate_pvc_monthly_cost(&pvc);
        if cost > 0.0 {
            *ns_cost.entry(format!("ns-{}", ns)).or_insert(0.0) += cost;
            total_cost += cost;
        }
    }

    nodes.extend(external_nodes.into_values());
    nodes.extend(cloud_nodes.into_values());

    // Update child counts and rolled-up estimated monthly costs for group nodes
    for node in &mut nodes {
        match node.node_type {
            NodeType::Namespace => {
                let ns_id = format!("ns-{}", node.name);
                node.child_count = ns_child_count.get(&ns_id).copied();
                node.estimated_monthly_cost = ns_cost
                    .get(&ns_id)
                    .copied()
                    .filter(|c| *c > 0.0)
                    .map(round_cents);
            }
            NodeType::Deployment => {
                node.child_count = deploy_child_count.get(&node.id).copied();
                node.estimated_monthly_cost = deploy_cost
                    .get(&node.id)
                    .copied()
                    .filter(|c| *c > 0.0)
                    .map(round_cents);
            }
            _ => {}
        }
    }

    GraphData {
        nodes,
        edges,
        errors,
        total_monthly_cost: (total_cost > 0.0).then(|| round_cents(total_cost)),
    }
}

/// Generate resource graph with Ingress -> Service -> Pod/Deployment tracing
#[command]
pub async fn generate_resource_graph(
    state: State<'_, AppState>,
    namespaces: Vec<String>,
) -> Result<GraphData, String> {
    let client = state.k8s.get_client().await.map_err(|e| e.to_string())?;

    let ns_future = async {
        let ns_api: Api<Namespace> = Api::all(client.clone());
        match list_metadata_paginated(&ns_api, "Namespaces").await {
            Ok(items) => (items, Vec::new()),
            Err(e) => {
                // When specific namespaces are already provided, we synthesize
                // Namespace nodes from `namespaces` so RBAC 403 doesn't fail the view.
                if !namespaces.is_empty() {
                    (Vec::new(), Vec::new())
                } else {
                    (Vec::new(), vec![e])
                }
            }
        }
    };

    // Optional fast check for ExternalName services in other namespaces pointing into ours.
    // Silently ignored if RBAC forbids cluster-wide service listing.
    let context = state.k8s.get_current_context().await.unwrap_or_default();
    let cluster_svc_future = async {
        if namespaces.is_empty() {
            return Vec::new();
        }
        if let Ok(cache) = EXTERNAL_SVC_CACHE.lock() {
            if let Some((ctx, at, svcs)) = cache.as_ref() {
                if *ctx == context && at.elapsed() < EXTERNAL_SVC_TTL {
                    return svcs.clone();
                }
            }
        }
        let svc_api: Api<Service> = Api::all(client.clone());
        match tokio::time::timeout(
            Duration::from_secs(5),
            list_paginated(&svc_api, "ClusterServices"),
        )
        .await
        {
            Ok(Ok(all)) => {
                let external: Vec<Service> = all
                    .into_iter()
                    .filter(|s| {
                        s.spec.as_ref().and_then(|sp| sp.type_.as_deref()) == Some("ExternalName")
                    })
                    .collect();
                if let Ok(mut cache) = EXTERNAL_SVC_CACHE.lock() {
                    *cache = Some((context.clone(), Instant::now(), external.clone()));
                }
                external
            }
            Ok(Err(e)) => {
                tracing::debug!("Skipping cross-namespace ExternalName lookup: {e}");
                Vec::new()
            }
            Err(_) => {
                tracing::warn!("Cross-namespace ExternalName lookup timed out after 5s");
                Vec::new()
            }
        }
    };

    // ConfigMaps are only read for a namespace-scoped view (they can be large
    // cluster-wide). Missing RBAC just means no ConfigMap-derived edges.
    let config_maps_future = async {
        if namespaces.is_empty() {
            Vec::new()
        } else {
            list_scoped::<ConfigMap>(&client, &namespaces, "ConfigMaps")
                .await
                .0
        }
    };

    let cluster_nodes_future = async {
        let node_api: Api<Node> = Api::all(client.clone());
        tokio::time::timeout(Duration::from_secs(5), list_paginated(&node_api, "Nodes"))
            .await
            .ok()
            .and_then(|res| res.ok())
            .unwrap_or_default()
    };

    let (
        (ns_list, ns_errors),
        (deployments, deploy_errors),
        (replicasets, rs_errors),
        (pods, pod_errors),
        (services, svc_errors),
        (ingresses, ing_errors),
        (network_policies, _np_errors),
        (pvcs, _pvc_errors),
        cluster_external_services,
        cluster_nodes,
        gateways,
        http_routes,
        (statefulsets, _sts_errors),
        rollouts,
        config_maps,
    ) = tokio::join!(
        ns_future,
        list_scoped::<Deployment>(&client, &namespaces, "Deployments"),
        list_metadata_scoped::<ReplicaSet>(&client, &namespaces, "ReplicaSets"),
        list_scoped::<Pod>(&client, &namespaces, "Pods"),
        list_scoped::<Service>(&client, &namespaces, "Services"),
        list_scoped::<Ingress>(&client, &namespaces, "Ingresses"),
        list_scoped::<NetworkPolicy>(&client, &namespaces, "NetworkPolicies"),
        list_scoped::<PersistentVolumeClaim>(&client, &namespaces, "PVCs"),
        cluster_svc_future,
        cluster_nodes_future,
        list_dynamic_scoped(
            &client,
            "gateway.networking.k8s.io",
            "v1",
            "Gateway",
            &namespaces
        ),
        list_dynamic_scoped(
            &client,
            "gateway.networking.k8s.io",
            "v1",
            "HTTPRoute",
            &namespaces
        ),
        list_scoped::<StatefulSet>(&client, &namespaces, "StatefulSets"),
        list_dynamic_scoped(&client, "argoproj.io", "v1alpha1", "Rollout", &namespaces),
        config_maps_future,
    );

    let extra_workloads: Vec<WorkloadInput> = rollouts
        .iter()
        .map(|r| workload_from_rollout(r, &deployments))
        .chain(statefulsets.iter().map(workload_from_statefulset))
        .collect();

    let mut errors = Vec::new();
    errors.extend(ns_errors);
    errors.extend(deploy_errors);
    errors.extend(rs_errors);
    errors.extend(pod_errors);
    errors.extend(svc_errors);
    errors.extend(ing_errors);

    let data = build_resource_graph_with_extras(
        ns_list,
        deployments,
        replicasets,
        pods,
        services,
        ingresses,
        network_policies,
        cluster_external_services,
        cluster_nodes,
        pvcs,
        gateways,
        http_routes,
        extra_workloads,
        config_maps,
        &namespaces,
        errors,
    );

    tracing::info!(
        "Generated resource tracing graph with {} nodes and {} edges",
        data.nodes.len(),
        data.edges.len()
    );

    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::apps::v1::{DeploymentSpec, DeploymentStatus};
    use k8s_openapi::api::core::v1::{ContainerStatus, PodStatus};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
    use std::collections::BTreeMap;

    #[test]
    fn expired_continue_token_is_detected_as_410() {
        let gone = kube::Error::Api(Box::new(kube::core::Status {
            code: 410,
            ..Default::default()
        }));
        let forbidden = kube::Error::Api(Box::new(kube::core::Status {
            code: 403,
            ..Default::default()
        }));
        assert!(is_expired_continue(&gone));
        assert!(!is_expired_continue(&forbidden));
    }

    #[test]
    fn test_btree_to_hashmap_with_data() {
        let mut btree = BTreeMap::new();
        btree.insert("app".to_string(), "nginx".to_string());
        btree.insert("env".to_string(), "prod".to_string());

        let result = btree_to_hashmap(Some(btree));

        assert_eq!(result.len(), 2);
        assert_eq!(result.get("app"), Some(&"nginx".to_string()));
        assert_eq!(result.get("env"), Some(&"prod".to_string()));
    }

    #[test]
    fn test_btree_to_hashmap_none() {
        let result = btree_to_hashmap(None);
        assert!(result.is_empty());
    }

    #[test]
    fn test_btree_to_hashmap_empty() {
        let btree: BTreeMap<String, String> = BTreeMap::new();
        let result = btree_to_hashmap(Some(btree));
        assert!(result.is_empty());
    }

    #[test]
    fn test_node_type_serialization() {
        assert_eq!(
            serde_json::to_string(&NodeType::Namespace).unwrap(),
            "\"namespace\""
        );
        assert_eq!(
            serde_json::to_string(&NodeType::Ingress).unwrap(),
            "\"ingress\""
        );
        assert_eq!(
            serde_json::to_string(&NodeType::Service).unwrap(),
            "\"service\""
        );
        assert_eq!(
            serde_json::to_string(&NodeType::Deployment).unwrap(),
            "\"deployment\""
        );
        assert_eq!(serde_json::to_string(&NodeType::Pod).unwrap(), "\"pod\"");
    }

    #[test]
    fn test_node_status_serialization() {
        assert_eq!(
            serde_json::to_string(&NodeStatus::Healthy).unwrap(),
            "\"healthy\""
        );
        assert_eq!(
            serde_json::to_string(&NodeStatus::Warning).unwrap(),
            "\"warning\""
        );
        assert_eq!(
            serde_json::to_string(&NodeStatus::Error).unwrap(),
            "\"error\""
        );
        assert_eq!(
            serde_json::to_string(&NodeStatus::Unknown).unwrap(),
            "\"unknown\""
        );
    }

    #[test]
    fn test_edge_type_serialization() {
        assert_eq!(serde_json::to_string(&EdgeType::Owns).unwrap(), "\"owns\"");
        assert_eq!(
            serde_json::to_string(&EdgeType::Contains).unwrap(),
            "\"contains\""
        );
        assert_eq!(
            serde_json::to_string(&EdgeType::Routes).unwrap(),
            "\"routes\""
        );
        assert_eq!(
            serde_json::to_string(&EdgeType::Selects).unwrap(),
            "\"selects\""
        );
    }

    #[test]
    fn test_build_resource_graph_traces_ingress_service_deployment_pod() {
        use k8s_openapi::api::core::v1::{ServicePort, ServiceSpec};
        use k8s_openapi::api::networking::v1::{
            HTTPIngressPath, HTTPIngressRuleValue, IngressBackend, IngressRule,
            IngressServiceBackend, IngressSpec, ServiceBackendPort,
        };
        use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;

        let deploy = Deployment {
            metadata: ObjectMeta {
                name: Some("api".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("deploy-uid".to_string()),
                ..Default::default()
            },
            spec: Some(DeploymentSpec {
                replicas: Some(1),
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                ready_replicas: Some(1),
                ..Default::default()
            }),
        };

        let rs = PartialObjectMeta::<ReplicaSet> {
            metadata: ObjectMeta {
                name: Some("api-rs".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("rs-uid".to_string()),
                owner_references: Some(vec![OwnerReference {
                    kind: "Deployment".to_string(),
                    name: "api".to_string(),
                    uid: "deploy-uid".to_string(),
                    ..Default::default()
                }]),
                ..Default::default()
            },
            ..Default::default()
        };

        let mut pod_labels = BTreeMap::new();
        pod_labels.insert("app".to_string(), "api".to_string());
        let pod = Pod {
            metadata: ObjectMeta {
                name: Some("api-pod-1".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("pod-uid".to_string()),
                labels: Some(pod_labels.clone()),
                owner_references: Some(vec![OwnerReference {
                    kind: "ReplicaSet".to_string(),
                    name: "api-rs".to_string(),
                    uid: "rs-uid".to_string(),
                    ..Default::default()
                }]),
                ..Default::default()
            },
            spec: None,
            status: Some(PodStatus {
                phase: Some("Running".to_string()),
                ..Default::default()
            }),
        };

        let mut selector = BTreeMap::new();
        selector.insert("app".to_string(), "api".to_string());
        let service = Service {
            metadata: ObjectMeta {
                name: Some("api-svc".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("svc-uid".to_string()),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                selector: Some(selector),
                type_: Some("ClusterIP".to_string()),
                ports: Some(vec![ServicePort {
                    port: 80,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            status: None,
        };

        let ingress = Ingress {
            metadata: ObjectMeta {
                name: Some("api-ing".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("ing-uid".to_string()),
                ..Default::default()
            },
            spec: Some(IngressSpec {
                rules: Some(vec![IngressRule {
                    host: Some("api.local".to_string()),
                    http: Some(HTTPIngressRuleValue {
                        paths: vec![HTTPIngressPath {
                            path: Some("/v1".to_string()),
                            path_type: "Prefix".to_string(),
                            backend: IngressBackend {
                                service: Some(IngressServiceBackend {
                                    name: "api-svc".to_string(),
                                    port: Some(ServiceBackendPort {
                                        number: Some(80),
                                        ..Default::default()
                                    }),
                                }),
                                ..Default::default()
                            },
                        }],
                    }),
                }]),
                ..Default::default()
            }),
            status: None,
        };

        let graph = build_resource_graph(
            vec![],
            vec![deploy],
            vec![rs],
            vec![pod],
            vec![service],
            vec![ingress],
            vec![],
            vec![],
            &["default".to_string()],
            vec![],
        );

        // Single-namespace mode omits outer Namespace node
        assert!(!graph
            .nodes
            .iter()
            .any(|n| n.node_type == NodeType::Namespace));
        assert_eq!(graph.nodes.len(), 4);
        assert_eq!(graph.edges.len(), 2);

        let deploy_node = graph
            .nodes
            .iter()
            .find(|n| n.id == "deploy-default-api")
            .unwrap();
        assert_eq!(deploy_node.parent_id, None);
        assert_eq!(deploy_node.child_count, Some(1));

        let pod_node = graph
            .nodes
            .iter()
            .find(|n| n.id == "pod-default-api-pod-1")
            .unwrap();
        assert_eq!(pod_node.parent_id.as_deref(), Some("deploy-default-api"));

        let svc_node = graph
            .nodes
            .iter()
            .find(|n| n.id == "svc-default-api-svc")
            .unwrap();
        assert_eq!(svc_node.subtitle.as_deref(), Some("ClusterIP :80"));
        assert_eq!(svc_node.status, NodeStatus::Healthy);

        let ing_node = graph
            .nodes
            .iter()
            .find(|n| n.id == "ing-default-api-ing")
            .unwrap();
        assert_eq!(ing_node.subtitle.as_deref(), Some("api.local"));
        assert_eq!(ing_node.status, NodeStatus::Healthy);

        assert!(graph.edges.iter().any(|e| {
            e.source == "ing-default-api-ing"
                && e.target == "svc-default-api-svc"
                && e.edge_type == EdgeType::Routes
                && e.label.as_deref() == Some("/v1")
        }));
        assert!(graph.edges.iter().any(|e| {
            e.source == "svc-default-api-svc"
                && e.target == "pod-default-api-pod-1"
                && e.edge_type == EdgeType::Selects
        }));
    }

    #[test]
    fn test_cross_namespace_external_portal_and_expansion() {
        use k8s_openapi::api::core::v1::{Container, EnvVar, PodSpec, ServicePort, ServiceSpec};
        use k8s_openapi::api::networking::v1::{
            NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicySpec,
        };

        let mut pod_labels = BTreeMap::new();
        pod_labels.insert("app".to_string(), "web".to_string());
        let web_pod = Pod {
            metadata: ObjectMeta {
                name: Some("web-1".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("web-pod-uid".to_string()),
                labels: Some(pod_labels),
                ..Default::default()
            },
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: "web".to_string(),
                    env: Some(vec![EnvVar {
                        name: "AUTH_URL".to_string(),
                        value: Some("http://auth-svc.auth.svc.cluster.local:8080".to_string()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: Some(PodStatus {
                phase: Some("Running".to_string()),
                ..Default::default()
            }),
        };

        let mut web_sel = BTreeMap::new();
        web_sel.insert("app".to_string(), "web".to_string());
        let web_svc = Service {
            metadata: ObjectMeta {
                name: Some("web-svc".to_string()),
                namespace: Some("default".to_string()),
                uid: Some("web-svc-uid".to_string()),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                selector: Some(web_sel),
                ports: Some(vec![ServicePort {
                    port: 80,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            status: None,
        };

        // NetworkPolicy allowing ingress-nginx namespace to reach web pods
        let mut ns_match = BTreeMap::new();
        ns_match.insert(
            "kubernetes.io/metadata.name".to_string(),
            "ingress-nginx".to_string(),
        );
        let netpol = NetworkPolicy {
            metadata: ObjectMeta {
                name: Some("allow-ingress".to_string()),
                namespace: Some("default".to_string()),
                ..Default::default()
            },
            spec: Some(NetworkPolicySpec {
                pod_selector: Some(LabelSelector::default()),
                ingress: Some(vec![NetworkPolicyIngressRule {
                    from: Some(vec![NetworkPolicyPeer {
                        namespace_selector: Some(LabelSelector {
                            match_labels: Some(ns_match),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
        };

        // 1) Viewing only "default": emits External nodes for "auth" and "ingress-nginx"
        let single = build_resource_graph(
            vec![],
            vec![],
            vec![],
            vec![web_pod.clone()],
            vec![web_svc.clone()],
            vec![],
            vec![netpol],
            vec![],
            &["default".to_string()],
            vec![],
        );

        let auth_ext = single
            .nodes
            .iter()
            .find(|n| n.id == "ext-auth-auth-svc")
            .unwrap();
        assert_eq!(auth_ext.node_type, NodeType::External);
        assert_eq!(auth_ext.namespace.as_deref(), Some("auth"));
        assert!(single.edges.iter().any(|e| {
            e.source == "pod-default-web-1"
                && e.target == "ext-auth-auth-svc"
                && e.edge_type == EdgeType::CrossNamespace
        }));

        let ing_ext = single
            .nodes
            .iter()
            .find(|n| n.id == "ext-ns-ingress-nginx")
            .unwrap();
        assert_eq!(ing_ext.node_type, NodeType::External);
        assert_eq!(ing_ext.namespace.as_deref(), Some("ingress-nginx"));
        assert!(single.edges.iter().any(|e| {
            e.source == "ext-ns-ingress-nginx"
                && e.target == "svc-default-web-svc"
                && e.edge_type == EdgeType::CrossNamespace
        }));

        // 2) After expanding "auth": real Service "svc-auth-auth-svc" replaces external placeholder
        let auth_svc = Service {
            metadata: ObjectMeta {
                name: Some("auth-svc".to_string()),
                namespace: Some("auth".to_string()),
                uid: Some("auth-svc-uid".to_string()),
                ..Default::default()
            },
            spec: Some(ServiceSpec::default()),
            status: None,
        };
        let expanded = build_resource_graph(
            vec![],
            vec![],
            vec![],
            vec![web_pod],
            vec![web_svc, auth_svc],
            vec![],
            vec![],
            vec![],
            &["default".to_string(), "auth".to_string()],
            vec![],
        );

        assert!(!expanded.nodes.iter().any(|n| n.id == "ext-auth-auth-svc"));
        assert!(expanded.nodes.iter().any(|n| n.id == "ns-default"));
        assert!(expanded.nodes.iter().any(|n| n.id == "ns-auth"));
        assert!(expanded.edges.iter().any(|e| {
            e.source == "pod-default-web-1"
                && e.target == "svc-auth-auth-svc"
                && e.edge_type == EdgeType::CrossNamespace
        }));
    }

    #[test]
    fn test_get_pod_status_running_ready() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("Running".to_string()),
                container_statuses: Some(vec![ContainerStatus {
                    name: "nginx".to_string(),
                    ready: true,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Healthy);
    }

    #[test]
    fn test_get_pod_status_running_not_ready() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("Running".to_string()),
                container_statuses: Some(vec![ContainerStatus {
                    name: "nginx".to_string(),
                    ready: false,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Warning);
    }

    #[test]
    fn test_get_pod_status_pending() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("Pending".to_string()),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Warning);
    }

    #[test]
    fn test_get_pod_status_failed() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("Failed".to_string()),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Error);
    }

    #[test]
    fn test_get_pod_status_succeeded() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("Succeeded".to_string()),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Healthy);
    }

    #[test]
    fn test_get_pod_status_unknown() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: Some(PodStatus {
                phase: Some("SomeUnknownPhase".to_string()),
                ..Default::default()
            }),
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Unknown);
    }

    #[test]
    fn test_get_pod_status_no_status() {
        let pod = Pod {
            metadata: ObjectMeta::default(),
            spec: None,
            status: None,
        };

        assert_eq!(get_pod_status(&pod), NodeStatus::Unknown);
    }

    #[test]
    fn test_get_deployment_status_healthy() {
        let deployment = Deployment {
            metadata: ObjectMeta::default(),
            spec: Some(DeploymentSpec {
                replicas: Some(3),
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                ready_replicas: Some(3),
                ..Default::default()
            }),
        };

        assert_eq!(get_deployment_status(&deployment), NodeStatus::Healthy);
    }

    #[test]
    fn test_get_deployment_status_warning() {
        let deployment = Deployment {
            metadata: ObjectMeta::default(),
            spec: Some(DeploymentSpec {
                replicas: Some(3),
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                ready_replicas: Some(2),
                ..Default::default()
            }),
        };

        assert_eq!(get_deployment_status(&deployment), NodeStatus::Warning);
    }

    #[test]
    fn test_get_deployment_status_error() {
        let deployment = Deployment {
            metadata: ObjectMeta::default(),
            spec: Some(DeploymentSpec {
                replicas: Some(3),
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                ready_replicas: Some(0),
                ..Default::default()
            }),
        };

        assert_eq!(get_deployment_status(&deployment), NodeStatus::Error);
    }

    #[test]
    fn test_get_deployment_status_zero_replicas() {
        let deployment = Deployment {
            metadata: ObjectMeta::default(),
            spec: Some(DeploymentSpec {
                replicas: Some(0),
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                ready_replicas: Some(0),
                ..Default::default()
            }),
        };

        // Scaled to zero on purpose: must not render as grey/unknown.
        assert_eq!(get_deployment_status(&deployment), NodeStatus::Healthy);
    }

    #[test]
    fn test_graph_node_serialization() {
        let node = GraphNode {
            id: "pod-1".to_string(),
            uid: "uid-123".to_string(),
            name: "nginx".to_string(),
            namespace: Some("default".to_string()),
            node_type: NodeType::Pod,
            status: NodeStatus::Healthy,
            labels: HashMap::new(),
            parent_id: Some("deploy-1".to_string()),
            ready_status: Some("1/1".to_string()),
            replicas: None,
            subtitle: None,
            is_group: false,
            child_count: None,
            estimated_monthly_cost: None,
            cloud_provider: None,
            cloud_service_kind: None,
        };

        let json = serde_json::to_string(&node).unwrap();
        assert!(json.contains("\"id\":\"pod-1\""));
        assert!(json.contains("\"node_type\":\"pod\""));
        assert!(json.contains("\"status\":\"healthy\""));
    }

    #[test]
    fn test_graph_edge_serialization() {
        let edge = GraphEdge {
            id: "edge-1".to_string(),
            source: "deploy-1".to_string(),
            target: "pod-1".to_string(),
            edge_type: EdgeType::Owns,
            label: Some("manages".to_string()),
        };

        let json = serde_json::to_string(&edge).unwrap();
        assert!(json.contains("\"edge_type\":\"owns\""));
        assert!(json.contains("\"source\":\"deploy-1\""));
    }

    #[test]
    fn test_cloud_service_detection_and_cost_estimation() {
        use k8s_openapi::api::core::v1::{
            Container, EnvVar, PodSpec, ResourceRequirements, ServicePort, ServiceSpec,
        };
        use k8s_openapi::apimachinery::pkg::api::resource::Quantity;

        let mut pod = Pod::default();
        pod.metadata.name = Some("api-pod".to_string());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = Some("pod-uid-1".to_string());
        pod.spec = Some(PodSpec {
            containers: vec![Container {
                name: "api".to_string(),
                env: Some(vec![
                    EnvVar {
                        name: "BUCKET_URL".to_string(),
                        value: Some("s3://my-assets-bucket/uploads".to_string()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "DDB_ARN".to_string(),
                        value: Some("arn:aws:dynamodb:us-east-1:123456789012:table/orders".to_string()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "DB_DSN".to_string(),
                        value: Some("postgres://admin:supersecret@app-db.abc123.us-east-1.rds.amazonaws.com:5432/app".to_string()),
                        ..Default::default()
                    },
                ]),
                resources: Some(ResourceRequirements {
                    requests: Some(BTreeMap::from([
                        ("cpu".to_string(), Quantity("500m".to_string())),
                        ("memory".to_string(), Quantity("1Gi".to_string())),
                    ])),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        });

        let mut lb_svc = Service::default();
        lb_svc.metadata.name = Some("api-lb".to_string());
        lb_svc.metadata.namespace = Some("default".to_string());
        lb_svc.metadata.uid = Some("svc-uid-1".to_string());
        lb_svc.spec = Some(ServiceSpec {
            type_: Some("LoadBalancer".to_string()),
            ports: Some(vec![ServicePort {
                port: 443,
                ..Default::default()
            }]),
            ..Default::default()
        });

        let graph = build_resource_graph_with_extras(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![pod],
            vec![lb_svc],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &["default".to_string()],
            Vec::new(),
        );

        let cloud_nodes: Vec<&GraphNode> = graph
            .nodes
            .iter()
            .filter(|n| n.node_type == NodeType::CloudService)
            .collect();
        assert_eq!(cloud_nodes.len(), 3);
        assert!(
            cloud_nodes
                .iter()
                .any(|n| n.cloud_service_kind.as_deref() == Some("S3")
                    && n.name == "my-assets-bucket")
        );
        assert!(cloud_nodes
            .iter()
            .any(|n| n.cloud_service_kind.as_deref() == Some("DynamoDB") && n.name == "orders"));
        let rds = cloud_nodes
            .iter()
            .find(|n| n.cloud_service_kind.as_deref() == Some("RDS"))
            .unwrap();
        assert_eq!(rds.name, "app-db");
        // Verify credentials were stripped from subtitle
        assert!(!rds
            .subtitle
            .as_deref()
            .unwrap_or("")
            .contains("supersecret"));

        let pod_node = graph
            .nodes
            .iter()
            .find(|n| n.node_type == NodeType::Pod)
            .unwrap();
        assert!(pod_node.estimated_monthly_cost.unwrap_or(0.0) > 15.0);
        assert!(graph.total_monthly_cost.unwrap_or(0.0) > 30.0);
    }

    #[test]
    fn test_external_lb_and_gateway_api_tracing() {
        use k8s_openapi::api::core::v1::{
            LoadBalancerIngress, LoadBalancerStatus, ServicePort, ServiceSpec,
        };
        use k8s_openapi::api::networking::v1::{
            IngressLoadBalancerIngress, IngressLoadBalancerStatus, IngressSpec, IngressStatus,
        };

        let mut ingress = Ingress::default();
        ingress.metadata.name = Some("web-ing".to_string());
        ingress.metadata.namespace = Some("default".to_string());
        ingress.metadata.uid = Some("ing-uid-1".to_string());
        ingress.spec = Some(IngressSpec {
            ingress_class_name: Some("alb".to_string()),
            ..Default::default()
        });
        ingress.status = Some(IngressStatus {
            load_balancer: Some(IngressLoadBalancerStatus {
                ingress: Some(vec![IngressLoadBalancerIngress {
                    hostname: Some("k8s-default-web-123.us-east-1.elb.amazonaws.com".to_string()),
                    ..Default::default()
                }]),
            }),
        });

        let mut svc = Service::default();
        svc.metadata.name = Some("api-svc".to_string());
        svc.metadata.namespace = Some("default".to_string());
        svc.metadata.uid = Some("svc-uid-2".to_string());
        svc.spec = Some(ServiceSpec {
            type_: Some("LoadBalancer".to_string()),
            ports: Some(vec![ServicePort {
                port: 80,
                ..Default::default()
            }]),
            ..Default::default()
        });
        svc.status = Some(k8s_openapi::api::core::v1::ServiceStatus {
            load_balancer: Some(LoadBalancerStatus {
                ingress: Some(vec![LoadBalancerIngress {
                    hostname: Some("a1b2c3-nlb.elb.us-east-1.amazonaws.com".to_string()),
                    ..Default::default()
                }]),
            }),
            ..Default::default()
        });

        let gw: DynamicObject = serde_json::from_value(serde_json::json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "Gateway",
            "metadata": { "name": "prod-gw", "namespace": "default", "uid": "gw-uid-1" },
            "spec": { "gatewayClassName": "aws-alb" },
            "status": {
                "addresses": [{ "type": "Hostname", "value": "gw-lb-999.us-east-1.elb.amazonaws.com" }]
            }
        }))
        .unwrap();

        let route: DynamicObject = serde_json::from_value(serde_json::json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "HTTPRoute",
            "metadata": { "name": "api-route", "namespace": "default", "uid": "route-uid-1" },
            "spec": {
                "parentRefs": [{ "name": "prod-gw" }],
                "rules": [{ "backendRefs": [{ "name": "api-svc", "port": 80 }] }]
            }
        }))
        .unwrap();

        let graph = build_resource_graph_with_extras(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![svc],
            vec![ingress],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![gw],
            vec![route],
            Vec::new(),
            Vec::new(),
            &["default".to_string()],
            Vec::new(),
        );

        let lb_nodes: Vec<&GraphNode> = graph
            .nodes
            .iter()
            .filter(|n| n.node_type == NodeType::CloudService)
            .collect();
        assert_eq!(lb_nodes.len(), 3);
        assert!(lb_nodes
            .iter()
            .any(|n| n.cloud_service_kind.as_deref() == Some("ALB")));
        assert!(graph
            .nodes
            .iter()
            .any(|n| n.node_type == NodeType::Gateway && n.name == "prod-gw"));
        assert!(graph.edges.iter().any(|e| e.source == "gw-default-prod-gw"
            && e.target == "svc-default-api-svc"
            && e.label.as_deref() == Some("api-route")));
    }

    #[test]
    fn test_scaled_zero_deployment_and_same_ns_service_edges() {
        use k8s_openapi::api::apps::v1::{DeploymentSpec, DeploymentStatus};
        use k8s_openapi::api::core::v1::{
            Container, EnvVar, PodSpec, PodTemplateSpec, ServicePort, ServiceSpec,
        };
        use k8s_openapi::api::networking::v1::{
            NetworkPolicyEgressRule, NetworkPolicyPeer, NetworkPolicySpec,
        };
        use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

        let make_deploy = |name: &str, envs: Vec<EnvVar>| -> Deployment {
            Deployment {
                metadata: ObjectMeta {
                    name: Some(name.to_string()),
                    namespace: Some("face-scan-stg".to_string()),
                    uid: Some(format!("uid-{name}")),
                    ..Default::default()
                },
                spec: Some(DeploymentSpec {
                    replicas: Some(0),
                    selector: LabelSelector {
                        match_labels: Some(BTreeMap::from([("app".to_string(), name.to_string())])),
                        ..Default::default()
                    },
                    template: PodTemplateSpec {
                        metadata: Some(ObjectMeta {
                            labels: Some(BTreeMap::from([("app".to_string(), name.to_string())])),
                            ..Default::default()
                        }),
                        spec: Some(PodSpec {
                            containers: vec![Container {
                                name: name.to_string(),
                                env: Some(envs),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }),
                    },
                    ..Default::default()
                }),
                status: Some(DeploymentStatus {
                    ready_replicas: Some(0),
                    ..Default::default()
                }),
            }
        };

        let make_svc = |name: &str| -> Service {
            Service {
                metadata: ObjectMeta {
                    name: Some(name.to_string()),
                    namespace: Some("face-scan-stg".to_string()),
                    uid: Some(format!("uid-svc-{name}")),
                    ..Default::default()
                },
                spec: Some(ServiceSpec {
                    selector: Some(BTreeMap::from([("app".to_string(), name.to_string())])),
                    ports: Some(vec![ServicePort {
                        port: 80,
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            }
        };

        let gw_deploy = make_deploy(
            "frs-gw",
            vec![EnvVar {
                name: "API_URL".to_string(),
                value: Some("http://frs-api:8080".to_string()),
                ..Default::default()
            }],
        );
        let api_deploy = make_deploy("frs-api", Vec::new());
        let inf_deploy = make_deploy("frs-inf-api", Vec::new());

        let np = NetworkPolicy {
            metadata: ObjectMeta {
                name: Some("api-to-inf".to_string()),
                namespace: Some("face-scan-stg".to_string()),
                ..Default::default()
            },
            spec: Some(NetworkPolicySpec {
                pod_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "app".to_string(),
                        "frs-api".to_string(),
                    )])),
                    ..Default::default()
                }),
                egress: Some(vec![NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(LabelSelector {
                            match_labels: Some(BTreeMap::from([(
                                "app".to_string(),
                                "frs-inf-api".to_string(),
                            )])),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
        };

        // A running Pod (not owned by the 0/0 Deployment) that the frs-inf-api
        // Service also selects: the Service must still link to the 0/0 Deployment.
        let stray_pod = Pod {
            metadata: ObjectMeta {
                name: Some("frs-inf-api-manual".to_string()),
                namespace: Some("face-scan-stg".to_string()),
                uid: Some("uid-stray".to_string()),
                labels: Some(BTreeMap::from([(
                    "app".to_string(),
                    "frs-inf-api".to_string(),
                )])),
                ..Default::default()
            },
            ..Default::default()
        };

        let graph = build_resource_graph_with_extras(
            Vec::new(),
            vec![gw_deploy, api_deploy, inf_deploy],
            Vec::new(),
            vec![stray_pod],
            vec![
                make_svc("frs-gw"),
                make_svc("frs-api"),
                make_svc("frs-inf-api"),
            ],
            Vec::new(),
            vec![np],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &["face-scan-stg".to_string()],
            Vec::new(),
        );

        // Service -> 0/0 Deployment fallback
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == "svc-face-scan-stg-frs-gw"
                && e.target == "deploy-face-scan-stg-frs-gw"
                && e.label.as_deref() == Some("0 pods")));
        // 0/0 Deployment -> same-NS Service via env
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == "deploy-face-scan-stg-frs-gw"
                && e.target == "svc-face-scan-stg-frs-api"
                && e.label.as_deref() == Some("calls")));
        // Same-NS NetworkPolicy egress -> target Service
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == "deploy-face-scan-stg-frs-api"
                && e.target == "svc-face-scan-stg-frs-inf-api"
                && e.label.as_deref() == Some("policy")));
        // Service matching a running Pod still links to the 0/0 Deployment
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == "svc-face-scan-stg-frs-inf-api"
                && e.target == "deploy-face-scan-stg-frs-inf-api"));
        // Scaled-to-zero Deployments are not rendered as unknown (grey)
        for n in graph
            .nodes
            .iter()
            .filter(|n| n.node_type == NodeType::Deployment)
        {
            assert_eq!(n.replicas.as_deref(), Some("0/0"));
            assert_eq!(n.status, NodeStatus::Healthy, "{} should not be grey", n.id);
        }
    }

    /// Regression: a namespace that runs only Argo Rollouts + a StatefulSet (no
    /// Deployments) showed Services with no outgoing edges, and the
    /// service-to-service calls defined in ConfigMaps were never drawn.
    #[test]
    fn test_rollouts_statefulsets_and_configmap_calls() {
        use k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus};
        use k8s_openapi::api::core::v1::{Container, ServiceSpec};
        use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

        let ns = "face-scan-stg";
        let rollout = |name: &str, pod_spec: serde_json::Value| -> DynamicObject {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "argoproj.io/v1alpha1",
                "kind": "Rollout",
                "metadata": { "name": name, "namespace": ns, "uid": format!("uid-ro-{name}") },
                "spec": {
                    "replicas": 0,
                    "template": {
                        "metadata": { "labels": { "app.kubernetes.io/name": name } },
                        "spec": pod_spec
                    }
                },
                "status": {}
            }))
            .unwrap()
        };
        let svc = |name: &str| Service {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                namespace: Some(ns.to_string()),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                selector: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    name.to_string(),
                )])),
                ..Default::default()
            }),
            ..Default::default()
        };
        let cm = |name: &str, data: &[(&str, &str)]| ConfigMap {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                namespace: Some(ns.to_string()),
                ..Default::default()
            },
            data: Some(
                data.iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            ..Default::default()
        };

        let rollouts = [
            // nginx gateway: calls come from a mounted ConfigMap volume
            rollout(
                "frs-gw",
                serde_json::json!({
                    "containers": [{ "name": "gw" }],
                    "volumes": [{ "name": "nginx-conf", "configMap": { "name": "frs-gw" } }]
                }),
            ),
            // API: calls come from envFrom ConfigMap
            rollout(
                "frs-api",
                serde_json::json!({
                    "containers": [{ "name": "api", "envFrom": [{ "configMapRef": { "name": "frs-api" } }] }]
                }),
            ),
            rollout(
                "frs-key-api",
                serde_json::json!({ "containers": [{ "name": "api" }] }),
            ),
            rollout(
                "frs-inf-api",
                serde_json::json!({ "containers": [{ "name": "api" }] }),
            ),
        ];
        let cache = StatefulSet {
            metadata: ObjectMeta {
                name: Some("frs-cache".to_string()),
                namespace: Some(ns.to_string()),
                ..Default::default()
            },
            spec: Some(StatefulSetSpec {
                replicas: Some(0),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta {
                        labels: Some(BTreeMap::from([(
                            "app.kubernetes.io/name".to_string(),
                            "frs-cache".to_string(),
                        )])),
                        ..Default::default()
                    }),
                    spec: Some(PodSpec {
                        containers: vec![Container {
                            name: "redis".to_string(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                },
                ..Default::default()
            }),
            status: Some(StatefulSetStatus::default()),
        };
        let workloads: Vec<WorkloadInput> = rollouts
            .iter()
            .map(|r| workload_from_rollout(r, &[]))
            .chain(std::iter::once(workload_from_statefulset(&cache)))
            .collect();

        let config_maps = vec![
            cm("frs-gw", &[(
                "server.conf",
                "location /api {\n  proxy_pass http://frs-api.face-scan-stg.svc.cluster.local:8080;\n}\n\
                 location /key { proxy_pass http://frs-key-api.face-scan-stg.svc.cluster.local:8080; }",
            )]),
            cm("frs-api", &[
                ("APP_NAME", "frs-api"),
                ("INFER_ENDPOINT", "http://frs-inf-api.face-scan-stg.svc.cluster.local:3000"),
                ("REDIS_ADDR", "frs-cache.face-scan-stg.svc.cluster.local:6379"),
                ("OTHER_NS", "http://frs-web.other-ns.svc.cluster.local"),
                ("S3_BUCKET", "sds-frs-face-scan-gkqf3-dev"),
                ("S3_BUCKET_REGION", "ap-southeast-1"),
                ("ES_ENDPOINT", "https://vpc-gosearch-dev.ap-southeast-1.es.amazonaws.com"),
            ]),
        ];

        let names = [
            "frs-gw",
            "frs-api",
            "frs-key-api",
            "frs-inf-api",
            "frs-cache",
            "frs-web",
            "api",
        ];
        let graph = build_resource_graph_with_extras(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            names.iter().map(|n| svc(n)).collect(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            workloads,
            config_maps,
            &[ns.to_string()],
            Vec::new(),
        );

        let has_edge = |src: &str, dst: &str| {
            graph
                .edges
                .iter()
                .any(|e| e.source == src && e.target == dst)
        };
        let ro = |n: &str| format!("rollout-{ns}-{n}");
        let sv = |n: &str| format!("svc-{ns}-{n}");

        // Rollouts / StatefulSets are drawn as workload groups, not grey
        let gw = graph
            .nodes
            .iter()
            .find(|n| n.id == ro("frs-gw"))
            .expect("rollout node");
        assert_eq!(gw.node_type, NodeType::Deployment);
        assert_eq!(gw.subtitle.as_deref(), Some("Rollout"));
        assert_eq!(gw.replicas.as_deref(), Some("0/0"));
        assert_eq!(gw.status, NodeStatus::Healthy);
        let sts = graph
            .nodes
            .iter()
            .find(|n| n.id == format!("sts-{ns}-frs-cache"))
            .expect("sts node");
        assert_eq!(sts.subtitle.as_deref(), Some("StatefulSet"));

        // Service -> 0/0 workload fallback
        assert!(has_edge(&sv("frs-gw"), &ro("frs-gw")));
        assert!(has_edge(&sv("frs-cache"), &format!("sts-{ns}-frs-cache")));
        // Calls from a mounted nginx ConfigMap
        assert!(has_edge(&ro("frs-gw"), &sv("frs-api")));
        assert!(has_edge(&ro("frs-gw"), &sv("frs-key-api")));
        // Calls from envFrom ConfigMap
        assert!(has_edge(&ro("frs-api"), &sv("frs-inf-api")));
        assert!(has_edge(&ro("frs-api"), &sv("frs-cache")));
        // Not a call: own Service, `location /api`, or another namespace
        assert!(!has_edge(&ro("frs-api"), &sv("frs-api")));
        assert!(!has_edge(&ro("frs-gw"), &sv("api")));
        assert!(!has_edge(&ro("frs-api"), &sv("frs-web")));

        // Cloud services from a 0/0 workload's ConfigMap: bare `S3_BUCKET` name
        // and an OpenSearch endpoint. `S3_BUCKET_REGION` is not a bucket.
        assert!(has_edge(
            &ro("frs-api"),
            "cloud-aws-s3-sds-frs-face-scan-gkqf3-dev"
        ));
        assert!(graph
            .edges
            .iter()
            .any(|e| e.source == ro("frs-api") && e.label.as_deref() == Some("OpenSearch")));
        assert!(!graph.nodes.iter().any(|n| n.name == "ap-southeast-1"));
    }
}
