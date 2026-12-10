//! Server configuration and shared accessors: config-derived defaults and the
//! selfLink builders.
//!
//! Handlers are plain methods on [`Server`]; the HTTP routing layer lives in
//! `routes` and the binary entrypoint in `main.rs`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use devcloud_s3::store::FileBucketStore;

use crate::job_submission::JobLocks;
use crate::validation::path_escape;

/// Service configuration. The shared S3 object store used by jobs.insert
/// load/extract is attached separately via [`Server::with_object_store`].
#[derive(Clone, Debug, Default)]
pub struct Config {
    pub addr: String,
    pub project: String,
    pub location: String,
    pub auth_mode: String,
    pub bearer_token: String,
    pub storage_path: String,
    pub max_rows_per_table: i64,
    pub max_request_bytes: i64,
    pub max_result_rows: i64,
    pub default_legacy_sql: bool,
}

pub struct Server {
    pub(crate) config: Config,
    /// `None` means "local GCS object store is not configured".
    pub(crate) object_store: Option<FileBucketStore>,
    /// Event-publisher seam: when enabled (binary only), successful mutations
    /// print `DEVCLOUD_EVENT {json}` lines on stdout for an events bridge.
    /// Defaults to off.
    pub(crate) events_enabled: bool,
    /// Per-table mutex registry. Handlers that must serialize a
    /// read-check-mutate sequence against one table (e.g. insertAll's
    /// insertId dedup + row-quota check) hold the corresponding lock for the
    /// whole sequence so concurrent requests against the same table can't
    /// both observe the pre-mutation snapshot before either one writes.
    table_locks: Mutex<HashMap<(String, String, String), Arc<Mutex<()>>>>,
    pub(crate) job_locks: JobLocks,
    /// Strict-mode `(bearer token, IAM member)` pairs; see `strict_auth`.
    pub(crate) principals: Vec<(String, String)>,
}

impl Server {
    pub fn new(config: Config) -> Self {
        Server {
            config,
            object_store: None,
            events_enabled: false,
            table_locks: Mutex::new(HashMap::new()),
            job_locks: JobLocks::default(),
            principals: Vec::new(),
        }
    }

    /// Attaches the shared S3 bucket store.
    pub fn with_object_store(mut self, store: FileBucketStore) -> Self {
        self.object_store = Some(store);
        self
    }

    /// Enables `DEVCLOUD_EVENT` stdout emission (standalone binary only).
    pub fn enable_events(mut self) -> Self {
        self.events_enabled = true;
        self
    }

    /// Never logs credentials or payload bodies, only resource identifiers.
    /// In single-binary mode the orchestrator installs an EVENT_SINK so events
    /// reach the dashboard relay without stdout. When `events_enabled` is set
    /// the stdout line is also emitted (standalone binary).
    pub(crate) fn emit_event(&self, event_type: &str, payload: serde_json::Value) {
        let json = serde_json::json!({
            "type": event_type,
            "service": "bigquery",
            "payload": payload,
        })
        .to_string();
        if let Some(tx) = crate::event_sink() {
            let _ = tx.send(json.clone());
        }
        if self.events_enabled {
            println!("DEVCLOUD_EVENT {json}");
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Returns the mutex guarding `(project_id, dataset_id, table_id)`,
    /// creating it on first use. Callers hold this for the duration of a
    /// read-check-mutate sequence to close TOCTOU windows between concurrent
    /// requests against the same table.
    pub(crate) fn table_lock(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
    ) -> Arc<Mutex<()>> {
        let key = (
            project_id.to_string(),
            dataset_id.to_string(),
            table_id.to_string(),
        );
        let mut locks = self.table_locks.lock().unwrap();
        Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    }

    pub(crate) fn default_location(&self) -> &str {
        if self.config.location.trim().is_empty() {
            "US"
        } else {
            &self.config.location
        }
    }

    pub(crate) fn max_request_bytes(&self) -> i64 {
        if self.config.max_request_bytes <= 0 {
            10 * 1024 * 1024
        } else {
            self.config.max_request_bytes
        }
    }

    pub(crate) fn max_rows_per_table(&self) -> i64 {
        if self.config.max_rows_per_table <= 0 {
            1_000_000
        } else {
            self.config.max_rows_per_table
        }
    }

    pub(crate) fn max_result_rows(&self) -> i64 {
        if self.config.max_result_rows <= 0 {
            10_000
        } else {
            self.config.max_result_rows
        }
    }

    pub(crate) fn effective_use_legacy_sql(&self, value: Option<bool>) -> bool {
        value.unwrap_or(self.config.default_legacy_sql)
    }

    pub fn project_id(&self) -> &str {
        let project = self.config.project.trim();
        if project.is_empty() {
            "devcloud"
        } else {
            project
        }
    }

    pub(crate) fn dataset_self_link(&self, project_id: &str, dataset_id: &str) -> String {
        format!(
            "/bigquery/v2/projects/{}/datasets/{}",
            path_escape(project_id),
            path_escape(dataset_id)
        )
    }

    pub(crate) fn table_self_link(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
    ) -> String {
        format!(
            "{}/tables/{}",
            self.dataset_self_link(project_id, dataset_id),
            path_escape(table_id)
        )
    }

    pub(crate) fn routine_self_link(
        &self,
        project_id: &str,
        dataset_id: &str,
        routine_id: &str,
    ) -> String {
        format!(
            "{}/routines/{}",
            self.dataset_self_link(project_id, dataset_id),
            path_escape(routine_id)
        )
    }
}

/// Current wall clock as Unix nanoseconds; etags use the nanosecond value and
/// the millisecond strings are derived from it.
pub(crate) fn now_unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before 1970")
        .as_nanos() as i64
}
