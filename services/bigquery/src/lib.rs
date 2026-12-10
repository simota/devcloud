//! devcloud BigQuery service.
//!
//! Foundation: the resource model (`model`), wire-compatible JSON encoding
//! (`wire_json`), on-disk persistence (`storage`), the response
//! envelope/error format (`responses`), shared request validation
//! (`validation`), and the dataset CRUD handlers (`dataset_handlers`).
//!
//! SQL engine: query parsing (`sql_parser`), expression/predicate
//! evaluation and aggregates (`sql_eval`), and query execution over stored
//! table data including query-job creation (`query_engine`).
//!
//! Resource + query-job handlers: table CRUD (`table_handlers`),
//! routine CRUD (`routine_handlers`), insertAll/list/`/queries`
//! (`tabledata_handlers`), and the job endpoints for QUERY jobs
//! (`job_handlers`: insert/get/list/cancel/delete + getQueryResults).
//!
//! Jobs and serving: copy/load/extract job execution over the shared S3
//! `FileBucketStore` (`job_load_extract`), IAM policy stubs (`iam_handlers`),
//! the routing/auth/multipart layer (`routes`), the tokio HTTP wire layer
//! (`http`), dashboard snapshots (`dashboard`), and the standalone binary
//! (`main.rs`, env-configured, `DEVCLOUD_EVENT` stdout bridge).

use std::sync::OnceLock;
use tokio::sync::mpsc::UnboundedSender;

static EVENT_SINK: OnceLock<UnboundedSender<String>> = OnceLock::new();

/// Installs a process-wide in-process sink for dashboard event JSON objects.
/// Called once by the single-binary orchestrator at startup. Each emitted event
/// is sent as the JSON object string `{"type":..,"service":..,"payload":..}`.
pub fn set_event_sink(tx: UnboundedSender<String>) {
    let _ = EVENT_SINK.set(tx);
}

/// Returns the installed event sink, if any.
pub(crate) fn event_sink() -> Option<&'static UnboundedSender<String>> {
    EVENT_SINK.get()
}

pub mod bi_engine;
pub mod dashboard;
pub mod dataset_handlers;
pub mod http;
pub mod iam_handlers;
pub mod introspect;
pub mod job_handlers;
pub mod job_load_extract;
mod job_submission;
pub mod load_parquet;
pub mod ml;
pub mod model;
pub mod model_handlers;
pub mod query_engine;
pub mod responses;
pub mod routes;
pub mod routine_exec;
pub mod routine_handlers;
pub mod server;
pub mod sql_eval;
pub mod sql_expr;
pub mod sql_parser;
pub mod storage;
pub mod storage_api;
pub mod strict_auth;
pub mod table_handlers;
pub mod tabledata_handlers;
pub mod timestamp;
pub mod validation;
pub mod wire_json;
