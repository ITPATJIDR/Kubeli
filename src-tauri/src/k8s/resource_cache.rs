use rusqlite::{params, Connection, OptionalExtension, Result as SqliteResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tauri::{command, State};

const MAX_DISK_CACHE_ROWS: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedResourceEntry {
    pub data: Value,
    pub updated_at_ms: i64,
}

/// Persistent SQLite resource cache for stale-while-revalidate startup hydration.
/// Secrets are explicitly excluded and never persisted to disk.
pub struct ResourceCacheStore {
    conn: Arc<Mutex<Connection>>,
}

pub fn is_sensitive_resource(resource_name: &str) -> bool {
    let lower = resource_name.trim().to_ascii_lowercase();
    lower == "secrets" || lower == "secret"
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn composite_key(context: &str, key: &str) -> String {
    format!("{}::{}", context, key)
}

impl ResourceCacheStore {
    pub fn new(db_path: PathBuf) -> SqliteResult<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let conn = Connection::open(&db_path)?;
        Self::migrate(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn migrate(conn: &Connection) -> SqliteResult<()> {
        conn.execute(
            "CREATE TABLE IF NOT EXISTS resource_cache (
                cache_key TEXT PRIMARY KEY,
                cluster_context TEXT NOT NULL,
                resource_name TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            )",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_resource_cache_updated
             ON resource_cache(updated_at_ms DESC)",
            [],
        )?;
        Ok(())
    }

    pub fn get(&self, context: &str, key: &str) -> Option<CachedResourceEntry> {
        if context.is_empty() || key.is_empty() {
            return None;
        }
        let full_key = composite_key(context, key);
        let conn = self.conn.lock().ok()?;
        let row: Option<(String, String, i64)> = conn
            .query_row(
                "SELECT resource_name, payload_json, updated_at_ms
                 FROM resource_cache
                 WHERE cache_key = ?1",
                params![full_key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .ok()?;

        let (resource_name, payload_json, updated_at_ms) = row?;
        if is_sensitive_resource(&resource_name) {
            return None;
        }
        let data: Value = serde_json::from_str(&payload_json).ok()?;
        Some(CachedResourceEntry {
            data,
            updated_at_ms,
        })
    }

    pub fn set(
        &self,
        context: &str,
        key: &str,
        resource_name: &str,
        data: &Value,
    ) -> Result<(), String> {
        if context.is_empty() || key.is_empty() || is_sensitive_resource(resource_name) {
            return Ok(());
        }
        let payload_json = serde_json::to_string(data).map_err(|e| e.to_string())?;
        let full_key = composite_key(context, key);
        let ts = now_epoch_ms();

        let conn = self
            .conn
            .lock()
            .map_err(|_| "Resource cache mutex poisoned".to_string())?;
        conn.execute(
            "INSERT INTO resource_cache (cache_key, cluster_context, resource_name, payload_json, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(cache_key) DO UPDATE SET
                cluster_context = excluded.cluster_context,
                resource_name = excluded.resource_name,
                payload_json = excluded.payload_json,
                updated_at_ms = excluded.updated_at_ms",
            params![full_key, context, resource_name, payload_json, ts],
        )
        .map_err(|e| e.to_string())?;

        conn.execute(
            "DELETE FROM resource_cache
             WHERE cache_key NOT IN (
                 SELECT cache_key FROM resource_cache
                 ORDER BY updated_at_ms DESC
                 LIMIT ?1
             )",
            params![MAX_DISK_CACHE_ROWS as i64],
        )
        .map_err(|e| e.to_string())?;

        Ok(())
    }

    pub fn clear(&self, context: Option<&str>) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Resource cache mutex poisoned".to_string())?;
        match context {
            Some(ctx) => conn
                .execute(
                    "DELETE FROM resource_cache WHERE cluster_context = ?1",
                    params![ctx],
                )
                .map_err(|e| e.to_string())?,
            None => conn
                .execute("DELETE FROM resource_cache", [])
                .map_err(|e| e.to_string())?,
        };
        Ok(())
    }
}

#[command]
pub async fn get_cached_resources(
    cache: State<'_, Arc<ResourceCacheStore>>,
    context: String,
    key: String,
) -> Result<Option<CachedResourceEntry>, String> {
    Ok(cache.get(&context, &key))
}

#[command]
pub async fn set_cached_resources(
    cache: State<'_, Arc<ResourceCacheStore>>,
    context: String,
    key: String,
    resource_name: String,
    data: Value,
) -> Result<(), String> {
    cache.set(&context, &key, &resource_name, &data)
}

#[command]
pub async fn clear_cluster_resource_cache(
    cache: State<'_, Arc<ResourceCacheStore>>,
    context: Option<String>,
) -> Result<(), String> {
    cache.clear(context.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stores_and_reads_non_sensitive_resources() {
        let store = ResourceCacheStore::new(PathBuf::from(":memory:")).unwrap();
        let payload = json!([{ "name": "pod-a" }]);
        store.set("dev", "Pods:default", "Pods", &payload).unwrap();

        let entry = store.get("dev", "Pods:default").expect("should exist");
        assert_eq!(entry.data, payload);
        assert!(entry.updated_at_ms > 0);
    }

    #[test]
    fn never_persists_secrets() {
        let store = ResourceCacheStore::new(PathBuf::from(":memory:")).unwrap();
        store
            .set(
                "dev",
                "Secrets:default",
                "Secrets",
                &json!([{ "name": "s1" }]),
            )
            .unwrap();
        assert!(store.get("dev", "Secrets:default").is_none());
    }

    #[test]
    fn clears_only_targeted_cluster_context() {
        let store = ResourceCacheStore::new(PathBuf::from(":memory:")).unwrap();
        store.set("ctx-a", "Pods:", "Pods", &json!([1])).unwrap();
        store.set("ctx-b", "Pods:", "Pods", &json!([2])).unwrap();

        store.clear(Some("ctx-a")).unwrap();
        assert!(store.get("ctx-a", "Pods:").is_none());
        assert!(store.get("ctx-b", "Pods:").is_some());
    }
}
