//! In-memory server state and the table-management operations.
//!
//! Mirrors `internal/services/dynamodb/{server,table_handlers,persistence}.rs`.
//! This part lands table lifecycle (Create/Describe/Delete/Update/List) plus the
//! static Describe{Limits,Endpoints} operations and the GSI/LSI/stream
//! description builders. Item operations, expressions, queries, and the HTTP
//! layer arrive in later parts.
//!
//! Each operation returns `Result<serde_json::Value, ApiError>`; the dispatch
//! layer renders the value (struct field order preserved, map keys sorted) and
//! errors to the wire. Table descriptions are assembled as `serde_json::Value`
//! built from the typed `model` structs so the success bodies match legacy
//! `map[string]any{"TableDescription": description}` envelopes exactly.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::attribute::{
    attribute_values_equal, item_key, project_item, validate_item_attribute_values,
};
use crate::errors::ApiError;
use crate::expression::{check_condition, match_filter, match_key_condition};
use crate::model::{
    AttributeDefinition, BackupDescription, BackupDetails, BackupSummary, BillingModeSummary,
    ContinuousBackupsDescription, GlobalSecondaryIndexDescription, IndexProjection, Item,
    KeySchemaElement, LocalSecondaryIndexDescription, PointInTimeRecoveryDescription,
    SourceTableDetails, StreamSpecification, TableDescription, Tag, TimeToLiveDescription,
};
use crate::persistence::PersistedState;
use crate::requests::{
    BackupArnRequest, BatchExecuteStatementRequest, BatchGetItemRequest, BatchWriteItemRequest,
    CreateBackupRequest, CreateTableRequest, DeleteItemRequest, DescribeStreamRequest,
    ExecuteStatementRequest, ExecuteTransactionRequest, GetItemRequest, GetRecordsRequest,
    GetShardIteratorRequest, GlobalSecondaryIndexRequest, GlobalSecondaryIndexUpdate,
    IndexProjectionRequest, ListBackupsRequest, ListStreamsRequest, ListTablesRequest,
    ListTagsOfResourceRequest, LocalSecondaryIndexRequest, PutItemRequest,
    PutResourcePolicyRequest, QueryRequest, ResourceArnRequest, RestoreTableFromBackupRequest,
    ScanRequest, TagResourceRequest, TransactGetItemsRequest, TransactWriteItem,
    TransactWriteItemsRequest, UntagResourceRequest, UpdateContinuousBackupsRequest,
    UpdateItemRequest, UpdateTableRequest, UpdateTimeToLiveRequest,
};
use crate::responses::{
    encode, BatchStatementError, BatchStatementResponse, DescribeEndpointsResponse,
    DescribeLimitsResponse, DescribeTableResponse, EndpointEntry, ListTablesResponse,
    SequenceNumberRange, ShardDescription, StreamDescription, StreamSummary,
    TableDescriptionResponse,
};
use crate::streams::{decode_iterator, encode_iterator, StreamIterator};
use crate::validation::{
    validate_attribute_definition_updates, validate_create_table_request,
    validate_stream_specification,
};
use crate::{time_util, wire_json};

/// The encoded legacy-wire body for a successful operation (field order preserved,
/// map keys sorted, HTML-escaped, trailing newline).
pub type OpResult = Result<Vec<u8>, ApiError>;

const DEFAULT_REGION: &str = "us-east-1";
const ACCOUNT_ID: &str = "000000000000";

/// Configuration mirroring the table-management subset of legacy `Config`.
#[derive(Clone, Debug, Default)]
pub struct Config {
    pub addr: String,
    pub region: String,
    pub auth_mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub storage_path: String,
    pub max_item_bytes: i64,
    pub max_tables: i64,
}

impl Config {
    fn region(&self) -> &str {
        if self.region.is_empty() {
            DEFAULT_REGION
        } else {
            &self.region
        }
    }

    fn max_tables(&self) -> i64 {
        if self.max_tables > 0 {
            self.max_tables
        } else {
            256
        }
    }
}

/// In-memory state for a single table. Mirrors legacy `tableState`.
#[derive(Clone, Debug)]
pub struct TableState {
    pub description: TableDescription,
    pub items: BTreeMap<String, Item>,
    pub stream_records: Vec<crate::model::StreamRecord>,
    pub tags: BTreeMap<String, String>,
    pub continuous_backups: Option<ContinuousBackupsDescription>,
    pub resource_policy: String,
    pub resource_policy_revision: String,
    pub auto_scaling: Option<crate::global_tables::TableAutoScalingState>,
    /// Lower bound on the TTL values held by `items`, so the per-request
    /// TTL sweep can skip tables where nothing can have expired yet. `None`
    /// means unknown (the next sweep scans and recomputes it).
    pub(crate) ttl_hint: Option<TtlHint>,
}

/// See [`TableState::ttl_hint`].
#[derive(Clone, Debug)]
pub(crate) struct TtlHint {
    /// The TTL attribute the bound was computed for.
    attribute: String,
    /// The smallest valid numeric TTL value of any item (by
    /// `compare_number_strings`, the comparator `ttl_item_expired` uses);
    /// `None` when no item carries one.
    min: Option<String>,
}

impl TtlHint {
    fn lower_to(&mut self, item: &Item) {
        if let Some(value) = ttl_number(item, &self.attribute) {
            let lower = self.min.as_deref().is_none_or(|m| {
                crate::number::compare_number_strings(value, m) == std::cmp::Ordering::Less
            });
            if lower {
                self.min = Some(value.to_string());
            }
        }
    }
}

impl TableState {
    fn new(description: TableDescription) -> Self {
        TableState {
            description,
            items: BTreeMap::new(),
            stream_records: Vec::new(),
            tags: BTreeMap::new(),
            continuous_backups: None,
            resource_policy: String::new(),
            resource_policy_revision: String::new(),
            auto_scaling: None,
            ttl_hint: None,
        }
    }
}

pub struct Server {
    config: Config,
    pub(crate) tables: BTreeMap<String, TableState>,
    backups: BTreeMap<String, crate::model::BackupDescription>,
    backup_tables: BTreeMap<String, TableDescription>,
    backup_items: BTreeMap<String, BTreeMap<String, Item>>,
    global_tables: BTreeMap<String, crate::global_tables::GlobalTableRecord>,
    dax: crate::dax::DaxState,
    pub(crate) dax_items: crate::dax_data::ItemCache,
    active_caller: Option<String>,
    active_auth_mode: Option<String>,
    load_err: Option<String>,
    /// Encoded (HTML-escaped, no trailing newline) `PersistedTable` JSON per
    /// table, valid as of the last successful `persist()`. Reused verbatim
    /// for tables not in `dirty_tables` so `persist()` doesn't re-encode the
    /// whole database on every mutation. Only updated after a persist write
    /// succeeds — see `persist()`.
    table_cache: BTreeMap<String, Vec<u8>>,
    /// Tables mutated since the last successful `persist()`; must be
    /// re-encoded on the next call. Cleared only on a successful persist, so
    /// a failed attempt leaves a table dirty until it is (re)persisted
    /// correctly — this never leaves a stale cache entry behind.
    dirty_tables: std::collections::BTreeSet<String>,
    /// Open journal extending the last snapshot (see `crate::journal`);
    /// `None` means the next write must rewrite `state.json`.
    journal: Option<crate::journal::Journal>,
    /// Whether a `state.journal` file may exist on disk.
    journal_on_disk: bool,
    /// Size of the last snapshot written (or loaded).
    snapshot_len: u64,
    /// Snapshots at least this large switch item writes to the journal.
    journal_threshold: u64,
    /// Item keys written by the in-flight operation, per table, with the
    /// table's stream length before the operation. Drained by
    /// `persist_items`.
    pending_items: BTreeMap<String, (std::collections::BTreeSet<String>, usize)>,
    /// Test hook: when set, used in place of the wall clock for `now_unix` /
    /// stream labels so success bodies are byte-reproducible.
    fixed_now_unix: Option<i64>,
    fixed_now_millis: Option<i64>,
}

impl Server {
    /// Builds a server, loading `state.json` from `config.storage_path` if present.
    pub fn new(config: Config) -> Self {
        let mut server = Server {
            config,
            tables: BTreeMap::new(),
            backups: BTreeMap::new(),
            backup_tables: BTreeMap::new(),
            backup_items: BTreeMap::new(),
            global_tables: BTreeMap::new(),
            dax: crate::dax::DaxState::default(),
            dax_items: crate::dax_data::ItemCache::default(),
            active_caller: None,
            active_auth_mode: None,
            load_err: None,
            table_cache: BTreeMap::new(),
            dirty_tables: std::collections::BTreeSet::new(),
            journal: None,
            journal_on_disk: false,
            snapshot_len: 0,
            journal_threshold: crate::journal::DEFAULT_JOURNAL_THRESHOLD,
            pending_items: BTreeMap::new(),
            fixed_now_unix: None,
            fixed_now_millis: None,
        };
        if !server.config.storage_path.is_empty() {
            if let Err(err) = server.load() {
                server.load_err = Some(err);
            }
        }
        server
    }

    /// Sets the transient caller access key used for IAM condition evaluation
    /// during the current request (or test).
    pub fn set_active_caller(&mut self, access_key: Option<String>) {
        self.active_caller = access_key;
    }

    /// Sets the transient auth mode for the current dispatched request.
    pub fn set_active_auth_mode(&mut self, auth_mode: Option<String>) {
        self.active_auth_mode = auth_mode;
    }

    fn enforces_iam_policy(&self) -> bool {
        let mode = self
            .active_auth_mode
            .as_deref()
            .unwrap_or(&self.config.auth_mode);
        mode.eq_ignore_ascii_case("strict")
    }

    fn caller_identity(&self) -> crate::iam::CallerIdentity {
        let key = self
            .active_caller
            .as_deref()
            .unwrap_or(&self.config.access_key_id);
        crate::iam::CallerIdentity::from_access_key(key, self.config.region())
    }

    fn authorize_table_op(
        &self,
        table_name: &str,
        action: &str,
        build: impl FnOnce(&TableState, &mut crate::iam::EvalContext),
    ) -> Result<(), ApiError> {
        if !self.enforces_iam_policy() {
            return Ok(());
        }
        let Some(state) = self.tables.get(table_name) else {
            return Ok(());
        };
        if state.resource_policy.trim().is_empty() {
            return Ok(());
        }
        let mut ctx = crate::iam::EvalContext::new(
            action,
            &state.description.table_arn,
            self.caller_identity(),
        )
        .with_resource_tags(&state.tags);
        build(state, &mut ctx);
        crate::iam::evaluate_resource_policy(&state.resource_policy, &ctx)
    }

    /// Pins the clock for deterministic tests (seconds + matching milliseconds).
    pub fn set_fixed_now(&mut self, unix_secs: i64) {
        self.fixed_now_unix = Some(unix_secs);
        self.fixed_now_millis = Some(unix_secs * 1000);
    }

    /// Pins the millisecond clock independently (for reproducing a stream label
    /// with a non-zero millisecond fraction).
    pub fn set_fixed_now_millis(&mut self, unix_millis: i64) {
        self.fixed_now_millis = Some(unix_millis);
    }

    pub fn load_err(&self) -> Option<&str> {
        self.load_err.as_deref()
    }

    /// The configured region (defaulted), for the SigV4 verifier.
    pub fn sigv4_region(&self) -> &str {
        self.config.region()
    }

    pub(crate) fn auth_mode(&self) -> &str {
        &self.config.auth_mode
    }

    /// The configured access key id (raw; the verifier defaults it).
    pub fn sigv4_access_key(&self) -> &str {
        &self.config.access_key_id
    }

    /// The configured secret access key (raw; the verifier defaults it).
    pub fn sigv4_secret(&self) -> &str {
        &self.config.secret_access_key
    }

    pub(crate) fn now_unix(&self) -> i64 {
        self.fixed_now_unix.unwrap_or_else(time_util::now_unix)
    }

    pub(crate) fn now_millis(&self) -> i64 {
        self.fixed_now_millis.unwrap_or_else(time_util::now_millis)
    }

    /// Appends a stream record for a write to the named table, if the table's
    /// stream is enabled. Mirrors `appendStreamRecordLocked`.
    fn append_stream_record(
        &mut self,
        table: &str,
        event_name: &str,
        old_item: Option<&Item>,
        new_item: Option<&Item>,
    ) {
        let region = self.config.region().to_string();
        let now = self.now_unix();
        let Some(state) = self.tables.get_mut(table) else {
            return;
        };
        if let Some(record) = crate::streams::build_stream_record(
            &state.description,
            &region,
            state.stream_records.len(),
            event_name,
            old_item,
            new_item,
            now,
        ) {
            state.stream_records.push(record);
        }
    }

    fn state_path(&self) -> std::path::PathBuf {
        std::path::Path::new(&self.config.storage_path).join("state.json")
    }

    fn load(&mut self) -> Result<(), String> {
        let path = self.state_path();
        let data = match std::fs::read(&path) {
            Ok(data) => data,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.to_string()),
        };
        let persisted = PersistedState::from_slice(&data).map_err(|e| e.to_string())?;
        let replay = crate::journal::read(std::path::Path::new(&self.config.storage_path), &data);
        self.snapshot_len = data.len() as u64;
        // Any journal (even a stale or torn one) is superseded by the
        // snapshot the first write takes, since `self.journal` stays `None`.
        self.journal_on_disk = replay.file_present;
        drop(data);
        let mut persisted = persisted;
        for record in replay.records {
            for change in record.tables {
                let Some(table) = persisted.tables.get_mut(&change.name) else {
                    continue;
                };
                table.description = change.description;
                for (key, item) in change.items {
                    match item {
                        Some(item) => {
                            table.items.insert(key, item);
                        }
                        None => {
                            table.items.remove(&key);
                        }
                    }
                }
                table.stream_records.truncate(change.stream_from);
                table.stream_records.extend(change.stream_records);
            }
        }
        for (name, table) in persisted.tables {
            let mut state = TableState {
                description: table.description,
                items: table.items,
                stream_records: table.stream_records,
                tags: table.tags,
                continuous_backups: table.continuous_backups,
                resource_policy: table.resource_policy,
                resource_policy_revision: table.resource_policy_revision,
                auto_scaling: table.auto_scaling,
                ttl_hint: None,
            };
            state.description.item_count = state.items.len() as i64;
            update_index_item_counts(&mut state);
            self.tables.insert(name, state);
        }
        self.backups = persisted.backups;
        self.backup_tables = persisted.backup_tables;
        self.backup_items = persisted.backup_items;
        self.global_tables = persisted.global_tables;
        self.dax.clusters = persisted.dax_clusters;
        self.dax.subnet_groups = persisted.dax_subnet_groups;
        self.dax.parameter_groups = persisted.dax_parameter_groups;
        Ok(())
    }

    /// Writes `state.json` byte-compatibly with legacy `persistLocked`.
    ///
    /// Only tables in `dirty_tables` (or missing from `table_cache`, e.g.
    /// right after `load()`) are re-encoded; every other table reuses its
    /// cached encoded bytes untouched, with no clone of its `items` /
    /// `stream_records`. The cache and dirty set are committed only after
    /// the write succeeds: if persisting fails, both are left exactly as
    /// they were, so a caller's in-memory rollback and the next persist
    /// attempt naturally re-encode the (now-reverted) table from scratch
    /// rather than reusing anything derived from the failed attempt.
    fn persist(&mut self) -> Result<(), ApiError> {
        if self.config.storage_path.is_empty() {
            return Ok(());
        }
        let dir = std::path::Path::new(&self.config.storage_path);
        std::fs::create_dir_all(dir)
            .map_err(|_| ApiError::internal("failed to persist dynamodb state"))?;

        let mut fresh: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for (name, state) in &self.tables {
            if self.dirty_tables.contains(name) || !self.table_cache.contains_key(name) {
                fresh.insert(name.clone(), encode_persisted_table(state));
            }
        }

        // Assemble `state.json` field-by-field so untouched tables reuse
        // their cached bytes verbatim. This must byte-for-byte match what
        // `wire_json::to_vec(&PersistedState { .. })` produces via derive.
        let mut buf = Vec::new();
        buf.extend_from_slice(b"{\"tables\":{");
        let mut first = true;
        for name in self.tables.keys() {
            if !first {
                buf.push(b',');
            }
            first = false;
            buf.extend_from_slice(&wire_json::marshal(name));
            buf.push(b':');
            let encoded = fresh
                .get(name)
                .or_else(|| self.table_cache.get(name))
                .expect("every table has fresh or cached encoded bytes");
            buf.extend_from_slice(encoded);
        }
        buf.push(b'}');
        if !self.backups.is_empty() {
            buf.extend_from_slice(b",\"backups\":");
            buf.extend_from_slice(&wire_json::marshal(&self.backups));
        }
        if !self.backup_tables.is_empty() {
            buf.extend_from_slice(b",\"backupTables\":");
            buf.extend_from_slice(&wire_json::marshal(&self.backup_tables));
        }
        if !self.backup_items.is_empty() {
            buf.extend_from_slice(b",\"backupItems\":");
            buf.extend_from_slice(&wire_json::marshal(&self.backup_items));
        }
        if !self.global_tables.is_empty() {
            buf.extend_from_slice(b",\"globalTables\":");
            buf.extend_from_slice(&wire_json::marshal(&self.global_tables));
        }
        if !self.dax.clusters.is_empty() {
            buf.extend_from_slice(b",\"daxClusters\":");
            buf.extend_from_slice(&wire_json::marshal(&self.dax.clusters));
        }
        if !self.dax.subnet_groups.is_empty() {
            buf.extend_from_slice(b",\"daxSubnetGroups\":");
            buf.extend_from_slice(&wire_json::marshal(&self.dax.subnet_groups));
        }
        if !self.dax.parameter_groups.is_empty() {
            buf.extend_from_slice(b",\"daxParameterGroups\":");
            buf.extend_from_slice(&wire_json::marshal(&self.dax.parameter_groups));
        }
        buf.push(b'}');
        buf.push(b'\n');

        let tmp = self.state_path().with_extension("json.tmp");
        std::fs::write(&tmp, &buf)
            .map_err(|_| ApiError::internal("failed to persist dynamodb state"))?;
        std::fs::rename(&tmp, self.state_path())
            .map_err(|_| ApiError::internal("failed to persist dynamodb state"))?;

        // The snapshot now holds everything: start a fresh journal bound to
        // it (or, below the threshold, drop any journal from a larger past).
        self.snapshot_len = buf.len() as u64;
        self.pending_items.clear();
        self.journal = None;
        if self.snapshot_len >= self.journal_threshold {
            // On failure the stale journal's header no longer matches the
            // new snapshot, so it is ignored on load; writes keep taking
            // snapshots until a journal starts.
            self.journal = crate::journal::Journal::start(dir, &buf).ok();
            self.journal_on_disk = true;
        } else if self.journal_on_disk {
            if std::fs::remove_file(crate::journal::journal_path(dir)).is_ok() {
                self.journal_on_disk = false;
            }
        }

        // Only commit cache/dirty updates once the write has landed.
        self.table_cache.extend(fresh);
        self.dirty_tables.clear();
        self.table_cache
            .retain(|name, _| self.tables.contains_key(name));
        Ok(())
    }

    /// Records that the in-flight operation wrote (or deleted) `key` in
    /// `table`. Call before appending the operation's stream records.
    fn note_item_write(&mut self, table: &str, key: &str) {
        let stream_len = self
            .tables
            .get(table)
            .map_or(0, |state| state.stream_records.len());
        self.pending_items
            .entry(table.to_string())
            .or_insert_with(|| (std::collections::BTreeSet::new(), stream_len))
            .0
            .insert(key.to_string());
    }

    /// Persists an item-level operation whose writes were recorded with
    /// `note_item_write`: appends one journal record when a journal is
    /// open, otherwise (small state, no journal yet, or journal due for
    /// compaction) rewrites the snapshot via `persist()`. Durability is the
    /// same either way: the bytes are written before the caller replies.
    fn persist_items(&mut self) -> Result<(), ApiError> {
        let pending = std::mem::take(&mut self.pending_items);
        let compact_at = self.snapshot_len.max(crate::journal::MIN_COMPACT_BYTES);
        let journal_usable = self.journal.as_ref().is_some_and(|j| j.bytes <= compact_at)
            && !self.config.storage_path.is_empty();
        if !journal_usable {
            return self.persist();
        }
        let mut changes = Vec::with_capacity(pending.len());
        for (name, (keys, stream_from)) in &pending {
            let Some(state) = self.tables.get(name) else {
                continue;
            };
            let stream_from = (*stream_from).min(state.stream_records.len());
            changes.push(crate::journal::TableChangeRef {
                name,
                description: &state.description,
                items: keys
                    .iter()
                    .map(|k| (k.as_str(), state.items.get(k)))
                    .collect(),
                stream_from,
                stream_records: &state.stream_records[stream_from..],
            });
        }
        let journal = self.journal.as_mut().expect("checked above");
        if journal.append(&changes).is_err() {
            // The file may now end in a torn line: never append after it.
            // The caller rolls back; the next write takes a snapshot.
            self.journal = None;
            return Err(ApiError::internal("failed to persist dynamodb state"));
        }
        Ok(())
    }

    /// Test hook: snapshot size from which item writes are journaled.
    pub fn set_journal_threshold(&mut self, bytes: u64) {
        self.journal_threshold = bytes;
    }

    /// Folds the journal into a fresh `state.json` snapshot.
    pub fn checkpoint(&mut self) -> Result<(), ApiError> {
        self.persist()
    }

    fn table_arn(&self, table_name: &str) -> String {
        format!(
            "arn:aws:dynamodb:{}:{ACCOUNT_ID}:table/{table_name}",
            self.config.region()
        )
    }

    // --- operations -------------------------------------------------------

    /// `ListTables`.
    pub fn list_tables(&self, request: &ListTablesRequest) -> OpResult {
        if request.limit < 0 || request.limit > 100 {
            return Err(ApiError::validation("limit must be between 1 and 100"));
        }
        let names: Vec<String> = self.tables.keys().cloned().collect(); // BTreeMap => sorted
        let mut start = 0usize;
        if !request.exclusive_start_table_name.is_empty() {
            match names
                .iter()
                .position(|n| n == &request.exclusive_start_table_name)
            {
                Some(i) => start = i + 1,
                None => {
                    return Err(ApiError::validation(
                        "exclusive start table name does not exist",
                    ))
                }
            }
        }
        if start > names.len() {
            start = names.len();
        }
        let mut end = names.len();
        if request.limit > 0 && start + (request.limit as usize) < end {
            end = start + request.limit as usize;
        }
        let last_evaluated = if end < names.len() {
            Some(names[end - 1].clone())
        } else {
            None
        };
        Ok(encode(&ListTablesResponse {
            table_names: names[start..end].to_vec(),
            last_evaluated_table_name: last_evaluated,
        }))
    }

    /// `CreateTable`.
    pub fn create_table(&mut self, request: &CreateTableRequest) -> OpResult {
        validate_create_table_request(request).map_err(ApiError::validation)?;

        let region = self.config.region().to_string();
        let mut description = TableDescription {
            attribute_definitions: request.attribute_definitions.clone(),
            billing_mode_summary: Some(BillingModeSummary {
                billing_mode: billing_mode(&request.billing_mode),
            }),
            creation_date_time: self.now_unix(),
            global_secondary_indexes: gsi_descriptions(
                &region,
                &request.table_name,
                &request.global_secondary_indexes,
            ),
            item_count: 0,
            key_schema: request.key_schema.clone(),
            latest_stream_arn: String::new(),
            latest_stream_label: String::new(),
            local_secondary_indexes: lsi_descriptions(
                &region,
                &request.table_name,
                &request.local_secondary_indexes,
            ),
            stream_specification: None,
            table_arn: self.table_arn(&request.table_name),
            table_name: request.table_name.clone(),
            table_size_bytes: 0,
            table_status: "ACTIVE".to_string(),
            time_to_live_description: None,
            global_table_version: String::new(),
            replicas: Vec::new(),
        };
        if request.stream_specification.stream_enabled {
            validate_stream_specification(&request.stream_specification)
                .map_err(ApiError::validation)?;
            self.enable_stream_description(&mut description, &request.stream_specification);
        }

        if self.tables.contains_key(&request.table_name) {
            return Err(ApiError::in_use("table already exists"));
        }
        if self.tables.len() as i64 >= self.config.max_tables() {
            return Err(ApiError::new(
                400,
                "LimitExceededException",
                "table limit exceeded",
            ));
        }
        self.tables.insert(
            request.table_name.clone(),
            TableState::new(description.clone()),
        );
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist() {
            self.tables.remove(&request.table_name);
            self.dirty_tables.remove(&request.table_name);
            return Err(err);
        }
        Ok(encode(&TableDescriptionResponse {
            table_description: description,
        }))
    }

    /// `DescribeTable`.
    pub fn describe_table(&self, table_name: &str) -> OpResult {
        if table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        self.authorize_table_op(table_name, "dynamodb:DescribeTable", |_, _| {})?;
        match self.tables.get(table_name) {
            Some(state) => Ok(encode(&DescribeTableResponse {
                table: state.description.clone(),
            })),
            None => Err(ApiError::not_found("table not found")),
        }
    }

    /// `DeleteTable`.
    pub fn delete_table(&mut self, table_name: &str) -> OpResult {
        if table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        self.authorize_table_op(table_name, "dynamodb:DeleteTable", |_, _| {})?;
        let removed = self.tables.remove(table_name);
        match removed {
            None => Err(ApiError::not_found("table not found")),
            Some(state) => {
                if let Err(err) = self.persist() {
                    self.tables.insert(table_name.to_string(), state);
                    return Err(err);
                }
                self.dax_items.remove_table(table_name);
                Ok(encode(&TableDescriptionResponse {
                    table_description: state.description,
                }))
            }
        }
    }

    /// `UpdateTable`.
    pub fn update_table(&mut self, request: &UpdateTableRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if !request.billing_mode.is_empty()
            && request.billing_mode != "PAY_PER_REQUEST"
            && request.billing_mode != "PROVISIONED"
        {
            return Err(ApiError::validation(
                "billing mode must be PAY_PER_REQUEST or PROVISIONED",
            ));
        }
        if let Some(spec) = &request.stream_specification {
            validate_stream_specification(spec).map_err(ApiError::validation)?;
        }

        if !self.tables.contains_key(&request.table_name) {
            return Err(ApiError::not_found("table not found"));
        }
        self.authorize_table_op(&request.table_name, "dynamodb:UpdateTable", |_, _| {})?;
        let region = self.config.region().to_string();
        let previous = self.tables[&request.table_name].description.clone();

        // Apply mutations to a working copy, then validate GSI updates before
        // committing — mirroring legacy rollback-on-error behavior.
        let mut description = previous.clone();
        if !request.billing_mode.is_empty() {
            description.billing_mode_summary = Some(BillingModeSummary {
                billing_mode: request.billing_mode.clone(),
            });
        }
        if let Some(spec) = &request.stream_specification {
            if spec.stream_enabled {
                self.enable_stream_description(&mut description, spec);
            } else {
                description.stream_specification = Some(StreamSpecification {
                    stream_enabled: false,
                    stream_view_type: String::new(),
                });
                description.latest_stream_arn = String::new();
                description.latest_stream_label = String::new();
            }
        }
        if !request.global_secondary_index_updates.is_empty() {
            apply_global_secondary_index_updates(
                &mut description,
                &region,
                &request.attribute_definitions,
                &request.global_secondary_index_updates,
            )
            .map_err(ApiError::validation)?;
        }
        if !request.replica_updates.is_empty() {
            crate::global_tables::apply_replica_updates(
                &mut description,
                &request.replica_updates,
            )?;
        }

        let state = self.tables.get_mut(&request.table_name).unwrap();
        state.description = description.clone();
        update_index_item_counts(state);
        let committed = state.description.clone();
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist() {
            self.tables
                .get_mut(&request.table_name)
                .unwrap()
                .description = previous;
            return Err(err);
        }
        Ok(encode(&TableDescriptionResponse {
            table_description: committed,
        }))
    }

    /// `DescribeLimits` — static.
    pub fn describe_limits(&self) -> Vec<u8> {
        encode(&DescribeLimitsResponse {
            account_max_read_capacity_units: 80000,
            account_max_write_capacity_units: 80000,
            table_max_read_capacity_units: 40000,
            table_max_write_capacity_units: 40000,
        })
    }

    /// `DescribeEndpoints` — static.
    pub fn describe_endpoints(&self) -> Vec<u8> {
        let address = if self.config.addr.is_empty() {
            "127.0.0.1:18000".to_string()
        } else {
            self.config.addr.clone()
        };
        encode(&DescribeEndpointsResponse {
            endpoints: vec![EndpointEntry {
                address,
                cache_period_in_minutes: 1440,
            }],
        })
    }

    fn max_item_bytes(&self) -> i64 {
        if self.config.max_item_bytes > 0 {
            self.config.max_item_bytes
        } else {
            400_000
        }
    }

    /// Validates attribute values and the encoded item size. Mirrors
    /// `validateItemSize`.
    fn validate_item_size(&self, value: &Item) -> Result<(), String> {
        validate_item_attribute_values(value)?;
        let encoded = crate::wire_json::marshal(value);
        if encoded.len() as i64 > self.max_item_bytes() {
            return Err(format!(
                "item size exceeds maximum of {} bytes",
                self.max_item_bytes()
            ));
        }
        Ok(())
    }

    // --- item operations --------------------------------------------------

    /// `PutItem`.
    pub fn put_item(&mut self, request: &PutItemRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if request.item.is_empty() {
            return Err(ApiError::validation("item is required"));
        }
        self.validate_item_size(&request.item)
            .map_err(ApiError::validation)?;
        let return_values = upper_or_none(&request.return_values);
        if !matches!(return_values.as_str(), "NONE" | "ALL_OLD") {
            return Err(ApiError::validation(
                "return values must be NONE or ALL_OLD",
            ));
        }
        let condition_failure_return =
            upper_or_none(&request.return_values_on_condition_check_failure);
        if !matches!(condition_failure_return.as_str(), "NONE" | "ALL_OLD") {
            return Err(ApiError::validation(
                "return values on condition check failure must be NONE or ALL_OLD",
            ));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }

        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.item).map_err(ApiError::validation)?;
        self.authorize_table_op(&request.table_name, "dynamodb:PutItem", |st, ctx| {
            if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &request.item) {
                ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
            }
            ctx.set_key(
                "dynamodb:Attributes",
                request.item.keys().cloned().collect(),
            );
            ctx.set_key("dynamodb:ReturnValues", vec![return_values.clone()]);
        })?;
        let state = self.tables.get(&request.table_name).unwrap();
        let old_item = state.items.get(&key).cloned();
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item.as_ref(),
        )
        .map_err(|msg| {
            ApiError::condition_check_failed(msg, &condition_failure_return, old_item.as_ref())
        })?;

        let existed = old_item.is_some();
        let stream_len = self.tables[&request.table_name].stream_records.len();
        self.note_item_write(&request.table_name, &key);
        let state = self.tables.get_mut(&request.table_name).unwrap();
        state.items.insert(key.clone(), request.item.clone());
        state.description.item_count = state.items.len() as i64;
        adjust_index_item_counts(state, old_item.as_ref(), Some(&request.item));
        self.dirty_tables.insert(request.table_name.clone());
        self.append_stream_record(
            &request.table_name,
            crate::streams::stream_event_name(existed, false),
            old_item.as_ref(),
            Some(&request.item),
        );
        if let Err(err) = self.persist_items() {
            let state = self.tables.get_mut(&request.table_name).unwrap();
            match &old_item {
                Some(prev) => {
                    state.items.insert(key, prev.clone());
                }
                None => {
                    state.items.remove(&key);
                }
            }
            state.stream_records.truncate(stream_len);
            state.description.item_count = state.items.len() as i64;
            update_index_item_counts(state);
            return Err(err);
        }

        let mut response = Map::new();
        if return_values == "ALL_OLD" {
            if let Some(prev) = &old_item {
                response.insert(
                    "Attributes".to_string(),
                    serde_json::to_value(prev).unwrap(),
                );
            }
        }
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `GetItem`.
    pub fn get_item(&self, request: &GetItemRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        self.authorize_table_op(&request.table_name, "dynamodb:GetItem", |st, ctx| {
            if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &request.key) {
                ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
            }
            let proj = crate::iam::projection_attributes(
                &request.projection_expression,
                &request.expression_attribute_names,
            );
            if proj.is_empty() {
                ctx.mark_unbounded("dynamodb:Attributes");
                ctx.set_key("dynamodb:Select", vec!["ALL_ATTRIBUTES".to_string()]);
            } else {
                ctx.set_key("dynamodb:Attributes", proj);
                ctx.set_key("dynamodb:Select", vec!["SPECIFIC_ATTRIBUTES".to_string()]);
            }
        })?;
        let mut response = Map::new();
        if let Some(found) = state.items.get(&key) {
            let projected = project_item(
                found,
                &request.projection_expression,
                &request.expression_attribute_names,
            );
            response.insert(
                "Item".to_string(),
                serde_json::to_value(&projected).unwrap(),
            );
        }
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `DeleteItem`.
    pub fn delete_item(&mut self, request: &DeleteItemRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        let return_values = upper_or_none(&request.return_values);
        if !matches!(return_values.as_str(), "NONE" | "ALL_OLD") {
            return Err(ApiError::validation(
                "return values must be NONE or ALL_OLD",
            ));
        }
        let condition_failure_return =
            upper_or_none(&request.return_values_on_condition_check_failure);
        if !matches!(condition_failure_return.as_str(), "NONE" | "ALL_OLD") {
            return Err(ApiError::validation(
                "return values on condition check failure must be NONE or ALL_OLD",
            ));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        self.authorize_table_op(&request.table_name, "dynamodb:DeleteItem", |st, ctx| {
            if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &request.key) {
                ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
            }
            ctx.set_key("dynamodb:Attributes", request.key.keys().cloned().collect());
            ctx.set_key("dynamodb:ReturnValues", vec![return_values.clone()]);
        })?;
        let state = self.tables.get(&request.table_name).unwrap();
        let old_item = state.items.get(&key).cloned();
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item.as_ref(),
        )
        .map_err(|msg| {
            ApiError::condition_check_failed(msg, &condition_failure_return, old_item.as_ref())
        })?;

        let stream_len = self.tables[&request.table_name].stream_records.len();
        self.note_item_write(&request.table_name, &key);
        let state = self.tables.get_mut(&request.table_name).unwrap();
        state.items.remove(&key);
        state.description.item_count = state.items.len() as i64;
        adjust_index_item_counts(state, old_item.as_ref(), None);
        // Append the REMOVE record (no-op if the stream is disabled or the item
        // did not exist).
        self.append_stream_record(&request.table_name, "REMOVE", old_item.as_ref(), None);
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist_items() {
            let state = self.tables.get_mut(&request.table_name).unwrap();
            if let Some(prev) = &old_item {
                state.items.insert(key, prev.clone());
            }
            state.stream_records.truncate(stream_len);
            state.description.item_count = state.items.len() as i64;
            update_index_item_counts(state);
            return Err(err);
        }

        let mut response = Map::new();
        if return_values == "ALL_OLD" {
            if let Some(prev) = &old_item {
                response.insert(
                    "Attributes".to_string(),
                    serde_json::to_value(prev).unwrap(),
                );
            }
        }
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `UpdateItem`.
    pub fn update_item(&mut self, request: &UpdateItemRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        let return_values = upper_or_none(&request.return_values);
        if !matches!(
            return_values.as_str(),
            "NONE" | "ALL_OLD" | "UPDATED_OLD" | "ALL_NEW" | "UPDATED_NEW"
        ) {
            return Err(ApiError::validation(
                "return values must be NONE, ALL_OLD, UPDATED_OLD, ALL_NEW, or UPDATED_NEW",
            ));
        }
        let condition_failure_return =
            upper_or_none(&request.return_values_on_condition_check_failure);
        if !matches!(condition_failure_return.as_str(), "NONE" | "ALL_OLD") {
            return Err(ApiError::validation(
                "return values on condition check failure must be NONE or ALL_OLD",
            ));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        self.authorize_table_op(&request.table_name, "dynamodb:UpdateItem", |st, ctx| {
            if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &request.key) {
                ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
            }
            let mut attrs: std::collections::BTreeSet<String> =
                request.key.keys().cloned().collect();
            for attr in crate::iam::update_expression_attributes(
                &request.update_expression,
                &request.expression_attribute_names,
            ) {
                attrs.insert(attr);
            }
            ctx.set_key("dynamodb:Attributes", attrs.into_iter().collect());
            ctx.set_key("dynamodb:ReturnValues", vec![return_values.clone()]);
        })?;

        let state = self.tables.get(&request.table_name).unwrap();
        let old_item = state.items.get(&key).cloned();
        // Working item starts as the existing item, or the key when absent.
        let mut updated = old_item.clone().unwrap_or_else(|| request.key.clone());

        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item.as_ref(),
        )
        .map_err(|msg| {
            ApiError::condition_check_failed(msg, &condition_failure_return, old_item.as_ref())
        })?;

        crate::update_expression::apply_update_expression(
            &mut updated,
            &request.update_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        )
        .map_err(ApiError::validation)?;

        self.validate_item_size(&updated)
            .map_err(ApiError::validation)?;

        let stream_len = self.tables[&request.table_name].stream_records.len();
        self.note_item_write(&request.table_name, &key);
        let state = self.tables.get_mut(&request.table_name).unwrap();
        let existed = old_item.is_some();
        state.items.insert(key.clone(), updated.clone());
        state.description.item_count = state.items.len() as i64;
        adjust_index_item_counts(state, old_item.as_ref(), Some(&updated));
        self.dirty_tables.insert(request.table_name.clone());
        self.append_stream_record(
            &request.table_name,
            crate::streams::stream_event_name(existed, false),
            old_item.as_ref(),
            Some(&updated),
        );
        if let Err(err) = self.persist_items() {
            let state = self.tables.get_mut(&request.table_name).unwrap();
            match &old_item {
                Some(prev) => {
                    state.items.insert(key, prev.clone());
                }
                None => {
                    state.items.remove(&key);
                }
            }
            state.stream_records.truncate(stream_len);
            state.description.item_count = state.items.len() as i64;
            update_index_item_counts(state);
            return Err(err);
        }

        let empty = Item::new();
        let old_ref = old_item.as_ref().unwrap_or(&empty);
        let mut response = Map::new();
        match return_values.as_str() {
            "NONE" => {}
            "ALL_NEW" => {
                response.insert(
                    "Attributes".to_string(),
                    serde_json::to_value(&updated).unwrap(),
                );
            }
            "ALL_OLD" => {
                if existed {
                    response.insert(
                        "Attributes".to_string(),
                        serde_json::to_value(old_ref).unwrap(),
                    );
                }
            }
            "UPDATED_NEW" => {
                let attrs = updated_attributes(old_ref, &updated);
                if !attrs.is_empty() {
                    response.insert(
                        "Attributes".to_string(),
                        serde_json::to_value(&attrs).unwrap(),
                    );
                }
            }
            "UPDATED_OLD" => {
                let attrs = updated_old_attributes(old_ref, &updated);
                if !attrs.is_empty() {
                    response.insert(
                        "Attributes".to_string(),
                        serde_json::to_value(&attrs).unwrap(),
                    );
                }
            }
            _ => unreachable!(),
        }
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `Query`.
    pub fn query(&self, request: &QueryRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if request.key_condition_expression.trim().is_empty() {
            return Err(ApiError::validation("key condition expression is required"));
        }
        crate::query::validate_select(&request.select, &request.projection_expression)
            .map_err(ApiError::validation)?;
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        if !request.index_name.is_empty()
            && !table_has_index(&state.description, &request.index_name)
        {
            return Err(ApiError::validation("index not found"));
        }
        self.authorize_table_op(&request.table_name, "dynamodb:Query", |st, ctx| {
            if !request.index_name.is_empty() {
                ctx.set_key("dynamodb:IndexName", vec![request.index_name.clone()]);
                ctx.index_arn = Some(format!(
                    "{}/index/{}",
                    st.description.table_arn, request.index_name
                ));
            }
            if let Some(lk) = crate::iam::leading_key_from_key_condition(
                &st.description,
                &request.index_name,
                &request.key_condition_expression,
                &request.expression_attribute_names,
                &request.expression_attribute_values,
            ) {
                ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
            } else {
                ctx.mark_unbounded("dynamodb:LeadingKeys");
            }
            let select = effective_select(&request.select, &request.projection_expression);
            ctx.set_key("dynamodb:Select", vec![select.clone()]);
            let proj = crate::iam::projection_attributes(
                &request.projection_expression,
                &request.expression_attribute_names,
            );
            if !proj.is_empty() {
                ctx.set_key("dynamodb:Attributes", proj);
            } else if select != "COUNT" {
                ctx.mark_unbounded("dynamodb:Attributes");
            }
        })?;
        let start_key =
            crate::query::start_key_string(&state.description, &request.exclusive_start_key)
                .map_err(ApiError::validation)?;
        let names = &request.expression_attribute_names;
        let values = &request.expression_attribute_values;
        let key_expr = &request.key_condition_expression;
        // Items failing the leading `pk = :v` conjunct can never match (see
        // `leading_key_equality`), so they are dropped before the sort
        // instead of being sorted and rejected one by one. The start-key
        // item is kept regardless: pagination resumes after it even when it
        // would not itself match.
        let leading = crate::expression::leading_key_equality(key_expr, names, values);
        let partition_prefix = leading.as_ref().and_then(|(attr, expected)| {
            crate::query::partition_key_prefix(
                &state.description,
                &request.index_name,
                attr,
                expected,
            )
        });
        let mut items = if let Some(prefix) = partition_prefix {
            // Base-table query on one partition: its items are one
            // contiguous key range, so only that range is visited.
            let partition = state
                .items
                .range::<str, _>((
                    std::ops::Bound::Included(prefix.as_str()),
                    std::ops::Bound::Unbounded,
                ))
                .take_while(|(key, _)| key.starts_with(prefix.as_str()));
            let start_outside = state
                .items
                .get_key_value(start_key.as_str())
                .filter(|(key, _)| !key.starts_with(prefix.as_str()));
            crate::query::sort_keyed_items(
                partition.chain(start_outside),
                &state.description,
                &request.index_name,
            )
        } else {
            crate::query::sorted_items_for_query_where(
                &state.items,
                &state.description,
                &request.index_name,
                |key, item| match &leading {
                    None => true,
                    Some((attr, expected)) => {
                        key == start_key
                            || item
                                .get(attr)
                                .is_some_and(|actual| attribute_values_equal(actual, expected))
                    }
                },
            )
        };
        if request.scan_index_forward == Some(false) {
            crate::query::reverse_items(&mut items);
        }
        let mut response = crate::query::collect_items(
            &state.description,
            &request.index_name,
            &items,
            request.limit,
            &start_key,
            &request.projection_expression,
            names,
            false,
            |candidate| match_key_condition(key_expr, names, values, candidate),
        )
        .map_err(ApiError::validation)?;
        crate::query::apply_select(&mut response, &request.select);
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `Scan`.
    pub fn scan(&self, request: &ScanRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        crate::query::validate_select(&request.select, &request.projection_expression)
            .map_err(ApiError::validation)?;
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        if !request.index_name.is_empty()
            && !table_has_index(&state.description, &request.index_name)
        {
            return Err(ApiError::validation("index not found"));
        }
        self.authorize_table_op(&request.table_name, "dynamodb:Scan", |st, ctx| {
            if !request.index_name.is_empty() {
                ctx.set_key("dynamodb:IndexName", vec![request.index_name.clone()]);
                ctx.index_arn = Some(format!(
                    "{}/index/{}",
                    st.description.table_arn, request.index_name
                ));
            }
            ctx.mark_unbounded("dynamodb:LeadingKeys");
            let select = effective_select(&request.select, &request.projection_expression);
            ctx.set_key("dynamodb:Select", vec![select.clone()]);
            let proj = crate::iam::projection_attributes(
                &request.projection_expression,
                &request.expression_attribute_names,
            );
            if !proj.is_empty() {
                ctx.set_key("dynamodb:Attributes", proj);
            } else if select != "COUNT" {
                ctx.mark_unbounded("dynamodb:Attributes");
            }
        })?;
        let start_key =
            crate::query::start_key_string(&state.description, &request.exclusive_start_key)
                .map_err(ApiError::validation)?;
        let items = crate::query::sorted_items_for_scan(
            &state.items,
            &state.description,
            &request.index_name,
        );
        let names = &request.expression_attribute_names;
        let values = &request.expression_attribute_values;
        let filter = &request.filter_expression;
        let mut response = crate::query::collect_items(
            &state.description,
            &request.index_name,
            &items,
            request.limit,
            &start_key,
            &request.projection_expression,
            names,
            true,
            |candidate| match_filter(filter, names, values, candidate),
        )
        .map_err(ApiError::validation)?;
        crate::query::apply_select(&mut response, &request.select);
        add_consumed_capacity(
            &mut response,
            &request.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `BatchGetItem`.
    pub fn batch_get_item(&self, request: &BatchGetItemRequest) -> OpResult {
        if request.request_items.is_empty() {
            return Err(ApiError::validation("request items are required"));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        let mut responses = Map::new();
        let mut consumed: Vec<Value> = Vec::new();
        for (table_name, table_request) in &request.request_items {
            let state = self
                .tables
                .get(table_name)
                .ok_or_else(|| ApiError::not_found("table not found"))?;
            if table_request.keys.is_empty() {
                return Err(ApiError::validation("keys are required"));
            }
            self.authorize_table_op(table_name, "dynamodb:BatchGetItem", |st, ctx| {
                ctx.set_key(
                    "dynamodb:EnclosingOperation",
                    vec!["BatchGetItem".to_string()],
                );
                let lks: Vec<String> = table_request
                    .keys
                    .iter()
                    .filter_map(|k| crate::iam::leading_key_from_item(&st.description, k))
                    .collect();
                if !lks.is_empty() {
                    ctx.set_key("dynamodb:LeadingKeys", lks);
                }
                let proj = crate::iam::projection_attributes(
                    &table_request.projection_expression,
                    &table_request.expression_attribute_names,
                );
                if proj.is_empty() {
                    ctx.mark_unbounded("dynamodb:Attributes");
                    ctx.set_key("dynamodb:Select", vec!["ALL_ATTRIBUTES".to_string()]);
                } else {
                    ctx.set_key("dynamodb:Attributes", proj);
                    ctx.set_key("dynamodb:Select", vec!["SPECIFIC_ATTRIBUTES".to_string()]);
                }
            })?;
            let mut found_items: Vec<Value> = Vec::new();
            for key_value in &table_request.keys {
                let key = item_key(&state.description, key_value).map_err(ApiError::validation)?;
                if let Some(found) = state.items.get(&key) {
                    let projected = project_item(
                        found,
                        &table_request.projection_expression,
                        &table_request.expression_attribute_names,
                    );
                    found_items.push(serde_json::to_value(&projected).unwrap());
                }
            }
            responses.insert(table_name.clone(), Value::Array(found_items));
            append_batch_consumed_capacity(
                &mut consumed,
                table_name,
                &request.return_consumed_capacity,
            );
        }
        let mut response = Map::new();
        response.insert("Responses".to_string(), Value::Object(responses));
        response.insert("UnprocessedKeys".to_string(), Value::Object(Map::new()));
        if !consumed.is_empty() {
            response.insert("ConsumedCapacity".to_string(), Value::Array(consumed));
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `BatchWriteItem`.
    pub fn batch_write_item(&mut self, request: &BatchWriteItemRequest) -> OpResult {
        if request.request_items.is_empty() {
            return Err(ApiError::validation("request items are required"));
        }
        if !valid_return_consumed_capacity(&request.return_consumed_capacity) {
            return Err(ApiError::validation(
                "return consumed capacity must be NONE, TOTAL, or INDEXES",
            ));
        }
        // Validate everything first, planning (table, key, put-or-delete) writes.
        let mut plan: Vec<PlannedWrite> = Vec::new();
        let mut consumed: Vec<Value> = Vec::new();
        for (table_name, writes) in &request.request_items {
            let state = self
                .tables
                .get(table_name)
                .ok_or_else(|| ApiError::not_found("table not found"))?;
            if writes.is_empty() {
                return Err(ApiError::validation("write requests are required"));
            }
            let mut batch_lks: Vec<String> = Vec::new();
            let mut batch_attrs: std::collections::BTreeSet<String> =
                std::collections::BTreeSet::new();
            for write in writes {
                if write.put_request.is_some() == write.delete_request.is_some() {
                    return Err(ApiError::validation(
                        "each write request must contain exactly one operation",
                    ));
                }
                if let Some(put) = &write.put_request {
                    if put.item.is_empty() {
                        return Err(ApiError::validation("put item is required"));
                    }
                    self.validate_item_size(&put.item)
                        .map_err(ApiError::validation)?;
                    let key =
                        item_key(&state.description, &put.item).map_err(ApiError::validation)?;
                    if let Some(lk) =
                        crate::iam::leading_key_from_item(&state.description, &put.item)
                    {
                        batch_lks.push(lk);
                    }
                    batch_attrs.extend(put.item.keys().cloned());
                    plan.push(PlannedWrite {
                        table: table_name.clone(),
                        key,
                        put: Some(put.item.clone()),
                    });
                }
                if let Some(del) = &write.delete_request {
                    let key =
                        item_key(&state.description, &del.key).map_err(ApiError::validation)?;
                    if let Some(lk) =
                        crate::iam::leading_key_from_item(&state.description, &del.key)
                    {
                        batch_lks.push(lk);
                    }
                    batch_attrs.extend(del.key.keys().cloned());
                    plan.push(PlannedWrite {
                        table: table_name.clone(),
                        key,
                        put: None,
                    });
                }
            }
            self.authorize_table_op(table_name, "dynamodb:BatchWriteItem", |_, ctx| {
                ctx.set_key(
                    "dynamodb:EnclosingOperation",
                    vec!["BatchWriteItem".to_string()],
                );
                if !batch_lks.is_empty() {
                    ctx.set_key("dynamodb:LeadingKeys", batch_lks);
                }
                if !batch_attrs.is_empty() {
                    ctx.set_key("dynamodb:Attributes", batch_attrs.into_iter().collect());
                }
            })?;
            append_batch_consumed_capacity(
                &mut consumed,
                table_name,
                &request.return_consumed_capacity,
            );
        }

        self.apply_planned_writes(&plan)?;

        let mut response = Map::new();
        response.insert("UnprocessedItems".to_string(), Value::Object(Map::new()));
        if !consumed.is_empty() {
            response.insert("ConsumedCapacity".to_string(), Value::Array(consumed));
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `TransactGetItems`.
    pub fn transact_get_items(&self, request: &TransactGetItemsRequest) -> OpResult {
        if request.transact_items.is_empty() {
            return Err(ApiError::validation("transaction items are required"));
        }
        let mut responses: Vec<Value> = Vec::new();
        for transaction_item in &request.transact_items {
            let get = transaction_item.get.as_ref().ok_or_else(|| {
                ApiError::validation("each transaction item must contain a Get operation")
            })?;
            if get.table_name.is_empty() {
                return Err(ApiError::validation("table name is required"));
            }
            let state = self
                .tables
                .get(&get.table_name)
                .ok_or_else(|| ApiError::not_found("table not found"))?;
            let key = item_key(&state.description, &get.key).map_err(ApiError::validation)?;
            self.authorize_table_op(&get.table_name, "dynamodb:GetItem", |st, ctx| {
                ctx.set_key(
                    "dynamodb:EnclosingOperation",
                    vec!["TransactGetItems".to_string()],
                );
                if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &get.key) {
                    ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
                }
                let proj = crate::iam::projection_attributes(
                    &get.projection_expression,
                    &get.expression_attribute_names,
                );
                if proj.is_empty() {
                    ctx.mark_unbounded("dynamodb:Attributes");
                    ctx.set_key("dynamodb:Select", vec!["ALL_ATTRIBUTES".to_string()]);
                } else {
                    ctx.set_key("dynamodb:Attributes", proj);
                    ctx.set_key("dynamodb:Select", vec!["SPECIFIC_ATTRIBUTES".to_string()]);
                }
            })?;
            match state.items.get(&key) {
                None => responses.push(Value::Object(Map::new())),
                Some(found) => {
                    let projected = project_item(
                        found,
                        &get.projection_expression,
                        &get.expression_attribute_names,
                    );
                    let mut entry = Map::new();
                    entry.insert(
                        "Item".to_string(),
                        serde_json::to_value(&projected).unwrap(),
                    );
                    responses.push(Value::Object(entry));
                }
            }
        }
        let mut response = Map::new();
        response.insert("Responses".to_string(), Value::Array(responses));
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `TransactWriteItems`.
    pub fn transact_write_items(&mut self, request: &TransactWriteItemsRequest) -> OpResult {
        if request.transact_items.is_empty() {
            return Err(ApiError::validation("transaction items are required"));
        }
        let mut plan: Vec<PlannedWrite> = Vec::new();
        let mut seen_keys: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        for transaction_item in &request.transact_items {
            if count_transact_write_operations(transaction_item) != 1 {
                return Err(ApiError::validation(
                    "each transaction item must contain exactly one operation",
                ));
            }
            let (table_name, key_values) = if let Some(put) = &transaction_item.put {
                (&put.table_name, &put.item)
            } else if let Some(update) = &transaction_item.update {
                (&update.table_name, &update.key)
            } else if let Some(delete) = &transaction_item.delete {
                (&delete.table_name, &delete.key)
            } else if let Some(check) = &transaction_item.condition_check {
                (&check.table_name, &check.key)
            } else {
                unreachable!("count_transact_write_operations guarantees exactly one operation")
            };
            if !table_name.is_empty() {
                if let Some(state) = self.tables.get(table_name) {
                    if let Ok(key) = item_key(&state.description, key_values) {
                        if !seen_keys.insert((table_name.clone(), key)) {
                            return Err(ApiError::validation(
                                "Transaction request cannot include multiple operations on one item",
                            ));
                        }
                    }
                }
            }
            if let Some(put) = &transaction_item.put {
                self.authorize_table_op(&put.table_name, "dynamodb:PutItem", |st, ctx| {
                    ctx.set_key(
                        "dynamodb:EnclosingOperation",
                        vec!["TransactWriteItems".to_string()],
                    );
                    if let Some(lk) = crate::iam::leading_key_from_item(&st.description, &put.item)
                    {
                        ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
                    }
                    ctx.set_key("dynamodb:Attributes", put.item.keys().cloned().collect());
                })?;
                plan.push(self.validate_transact_put(put)?);
            } else if let Some(update) = &transaction_item.update {
                self.authorize_table_op(&update.table_name, "dynamodb:UpdateItem", |st, ctx| {
                    ctx.set_key(
                        "dynamodb:EnclosingOperation",
                        vec!["TransactWriteItems".to_string()],
                    );
                    if let Some(lk) =
                        crate::iam::leading_key_from_item(&st.description, &update.key)
                    {
                        ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
                    }
                    let mut attrs: std::collections::BTreeSet<String> =
                        update.key.keys().cloned().collect();
                    for attr in crate::iam::update_expression_attributes(
                        &update.update_expression,
                        &update.expression_attribute_names,
                    ) {
                        attrs.insert(attr);
                    }
                    ctx.set_key("dynamodb:Attributes", attrs.into_iter().collect());
                })?;
                plan.push(self.validate_transact_update(update)?);
            } else if let Some(delete) = &transaction_item.delete {
                self.authorize_table_op(&delete.table_name, "dynamodb:DeleteItem", |st, ctx| {
                    ctx.set_key(
                        "dynamodb:EnclosingOperation",
                        vec!["TransactWriteItems".to_string()],
                    );
                    if let Some(lk) =
                        crate::iam::leading_key_from_item(&st.description, &delete.key)
                    {
                        ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
                    }
                    ctx.set_key("dynamodb:Attributes", delete.key.keys().cloned().collect());
                })?;
                plan.push(self.validate_transact_delete(delete)?);
            } else if let Some(check) = &transaction_item.condition_check {
                self.authorize_table_op(
                    &check.table_name,
                    "dynamodb:ConditionCheckItem",
                    |st, ctx| {
                        ctx.set_key(
                            "dynamodb:EnclosingOperation",
                            vec!["TransactWriteItems".to_string()],
                        );
                        if let Some(lk) =
                            crate::iam::leading_key_from_item(&st.description, &check.key)
                        {
                            ctx.set_key("dynamodb:LeadingKeys", vec![lk]);
                        }
                        ctx.set_key("dynamodb:Attributes", check.key.keys().cloned().collect());
                    },
                )?;
                self.validate_transact_condition_check(check)?;
            }
        }
        self.apply_planned_writes(&plan)?;
        Ok(crate::wire_json::to_vec(&Value::Object(Map::new())))
    }

    /// Applies validated writes and persists, rolling back item state on a
    /// persistence failure. Mirrors the apply/persist/restore tail shared by
    /// BatchWriteItem and TransactWriteItems.
    fn apply_planned_writes(&mut self, plan: &[PlannedWrite]) -> Result<(), ApiError> {
        // Back up affected items for rollback.
        let mut backups: Vec<(String, String, Option<Item>)> = Vec::new();
        let mut touched: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for write in plan {
            if let Some(state) = self.tables.get(&write.table) {
                backups.push((
                    write.table.clone(),
                    write.key.clone(),
                    state.items.get(&write.key).cloned(),
                ));
            }
        }
        for write in plan {
            self.note_item_write(&write.table, &write.key);
            let state = self.tables.get_mut(&write.table).unwrap();
            let prev = match &write.put {
                Some(item) => state.items.insert(write.key.clone(), item.clone()),
                None => state.items.remove(&write.key),
            };
            adjust_index_item_counts(state, prev.as_ref(), write.put.as_ref());
            touched.insert(write.table.clone());
        }
        for table in &touched {
            let state = self.tables.get_mut(table).unwrap();
            state.description.item_count = state.items.len() as i64;
        }
        for table in &touched {
            self.dirty_tables.insert(table.clone());
        }
        if let Err(err) = self.persist_items() {
            for (table, key, prev) in backups.into_iter().rev() {
                if let Some(state) = self.tables.get_mut(&table) {
                    match prev {
                        Some(item) => {
                            state.items.insert(key, item);
                        }
                        None => {
                            state.items.remove(&key);
                        }
                    }
                }
            }
            for table in &touched {
                if let Some(state) = self.tables.get_mut(table) {
                    state.description.item_count = state.items.len() as i64;
                    update_index_item_counts(state);
                }
            }
            return Err(err);
        }
        Ok(())
    }

    fn validate_transact_put(
        &self,
        request: &crate::requests::TransactPut,
    ) -> Result<PlannedWrite, ApiError> {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if request.item.is_empty() {
            return Err(ApiError::validation("item is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.item).map_err(ApiError::validation)?;
        let old_item = state.items.get(&key);
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item,
        )
        .map_err(|_| transaction_cancelled())?;
        self.validate_item_size(&request.item)
            .map_err(ApiError::validation)?;
        Ok(PlannedWrite {
            table: request.table_name.clone(),
            key,
            put: Some(request.item.clone()),
        })
    }

    fn validate_transact_update(
        &self,
        request: &crate::requests::TransactUpdate,
    ) -> Result<PlannedWrite, ApiError> {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        let old_item = state.items.get(&key).cloned();
        let mut updated = old_item.clone().unwrap_or_else(|| request.key.clone());
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item.as_ref(),
        )
        .map_err(|_| transaction_cancelled())?;
        crate::update_expression::apply_update_expression(
            &mut updated,
            &request.update_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        )
        .map_err(ApiError::validation)?;
        self.validate_item_size(&updated)
            .map_err(ApiError::validation)?;
        Ok(PlannedWrite {
            table: request.table_name.clone(),
            key,
            put: Some(updated),
        })
    }

    fn validate_transact_delete(
        &self,
        request: &crate::requests::TransactDelete,
    ) -> Result<PlannedWrite, ApiError> {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        let old_item = state.items.get(&key);
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item,
        )
        .map_err(|_| transaction_cancelled())?;
        Ok(PlannedWrite {
            table: request.table_name.clone(),
            key,
            put: None,
        })
    }

    fn validate_transact_condition_check(
        &self,
        request: &crate::requests::TransactConditionCheck,
    ) -> Result<(), ApiError> {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if request.condition_expression.trim().is_empty() {
            return Err(ApiError::validation("condition expression is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let key = item_key(&state.description, &request.key).map_err(ApiError::validation)?;
        let old_item = state.items.get(&key);
        check_condition(
            &request.condition_expression,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
            old_item,
        )
        .map_err(|_| transaction_cancelled())?;
        Ok(())
    }

    /// `ExecuteStatement` (PartiQL SELECT).
    pub fn execute_statement(&self, request: &ExecuteStatementRequest) -> OpResult {
        let statement = crate::partiql::parse_select(&request.statement, &request.parameters)
            .map_err(ApiError::validation)?;
        let state = self
            .tables
            .get(&statement.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        self.authorize_partiql_select(&statement)?;
        let source = crate::query::sorted_items_for_query(&state.items, &state.description, "");
        let mut items: Vec<Value> = Vec::new();
        for candidate in &source {
            if !crate::partiql::conditions_match(&candidate.value, &statement.conditions) {
                continue;
            }
            let projected = crate::partiql::project_item(&candidate.value, &statement.projections);
            items.push(serde_json::to_value(&projected).unwrap());
            if request.limit > 0 && items.len() as i64 == request.limit {
                break;
            }
        }
        let mut response = Map::new();
        response.insert("Items".to_string(), Value::Array(items));
        add_consumed_capacity(
            &mut response,
            &statement.table_name,
            &request.return_consumed_capacity,
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `BatchExecuteStatement` (per-statement PartiQL SELECT; errors are reported
    /// inline rather than failing the whole batch).
    pub fn batch_execute_statement(&self, request: &BatchExecuteStatementRequest) -> OpResult {
        if request.statements.is_empty() {
            return Err(ApiError::validation("statements are required"));
        }
        if request.statements.len() > 25 {
            return Err(ApiError::validation(
                "statements must contain 25 or fewer entries",
            ));
        }
        let mut responses: Vec<BatchStatementResponse> = Vec::new();
        let mut consumed: Vec<Value> = Vec::new();
        for statement_request in &request.statements {
            let statement = match crate::partiql::parse_select(
                &statement_request.statement,
                &statement_request.parameters,
            ) {
                Ok(s) => s,
                Err(msg) => {
                    responses.push(BatchStatementResponse {
                        error: Some(BatchStatementError {
                            code: "ValidationError".to_string(),
                            message: msg,
                        }),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let Some(state) = self.tables.get(&statement.table_name) else {
                responses.push(BatchStatementResponse {
                    error: Some(BatchStatementError {
                        code: "ResourceNotFound".to_string(),
                        message: "table not found".to_string(),
                    }),
                    table_name: statement.table_name.clone(),
                    ..Default::default()
                });
                append_batch_consumed_capacity(
                    &mut consumed,
                    &statement.table_name,
                    &request.return_consumed_capacity,
                );
                continue;
            };
            if let Err(err) = self.authorize_partiql_select(&statement) {
                responses.push(BatchStatementResponse {
                    error: Some(BatchStatementError {
                        code: "AccessDenied".to_string(),
                        message: err.message,
                    }),
                    table_name: statement.table_name.clone(),
                    ..Default::default()
                });
                append_batch_consumed_capacity(
                    &mut consumed,
                    &statement.table_name,
                    &request.return_consumed_capacity,
                );
                continue;
            }
            if !crate::partiql::conditions_cover_key(&state.description, &statement.conditions) {
                responses.push(BatchStatementResponse {
                    error: Some(BatchStatementError {
                        code: "ValidationError".to_string(),
                        message:
                            "SELECT statement must include equality conditions for all key attributes"
                                .to_string(),
                    }),
                    table_name: statement.table_name.clone(),
                    ..Default::default()
                });
                append_batch_consumed_capacity(
                    &mut consumed,
                    &statement.table_name,
                    &request.return_consumed_capacity,
                );
                continue;
            }
            let mut found: Option<Item> = None;
            for candidate in
                crate::query::sorted_items_for_query(&state.items, &state.description, "")
            {
                if crate::partiql::conditions_match(&candidate.value, &statement.conditions) {
                    found = Some(crate::partiql::project_item(
                        &candidate.value,
                        &statement.projections,
                    ));
                    break;
                }
            }
            responses.push(BatchStatementResponse {
                item: found,
                table_name: statement.table_name.clone(),
                ..Default::default()
            });
            append_batch_consumed_capacity(
                &mut consumed,
                &statement.table_name,
                &request.return_consumed_capacity,
            );
        }
        let mut response = Map::new();
        response.insert(
            "Responses".to_string(),
            serde_json::to_value(&responses).unwrap(),
        );
        if !consumed.is_empty() {
            response.insert("ConsumedCapacity".to_string(), Value::Array(consumed));
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `ExecuteTransaction` (PartiQL SELECT; any failure fails the whole call).
    pub fn execute_transaction(&self, request: &ExecuteTransactionRequest) -> OpResult {
        if request.transact_statements.is_empty() {
            return Err(ApiError::validation("transaction statements are required"));
        }
        if request.transact_statements.len() > 100 {
            return Err(ApiError::validation(
                "transaction statements must contain 100 or fewer entries",
            ));
        }
        let mut responses: Vec<BatchStatementResponse> = Vec::new();
        let mut consumed: Vec<Value> = Vec::new();
        for statement_request in &request.transact_statements {
            let statement = crate::partiql::parse_select(
                &statement_request.statement,
                &statement_request.parameters,
            )
            .map_err(ApiError::validation)?;
            let state = self
                .tables
                .get(&statement.table_name)
                .ok_or_else(|| ApiError::not_found("table not found"))?;
            self.authorize_partiql_select(&statement)?;
            if !crate::partiql::conditions_cover_key(&state.description, &statement.conditions) {
                return Err(ApiError::validation(
                    "SELECT statement must include equality conditions for all key attributes",
                ));
            }
            let mut found: Option<Item> = None;
            for candidate in
                crate::query::sorted_items_for_query(&state.items, &state.description, "")
            {
                if crate::partiql::conditions_match(&candidate.value, &statement.conditions) {
                    found = Some(crate::partiql::project_item(
                        &candidate.value,
                        &statement.projections,
                    ));
                    break;
                }
            }
            responses.push(BatchStatementResponse {
                item: found,
                table_name: statement.table_name.clone(),
                ..Default::default()
            });
            append_batch_consumed_capacity(
                &mut consumed,
                &statement.table_name,
                &request.return_consumed_capacity,
            );
        }
        let mut response = Map::new();
        response.insert(
            "Responses".to_string(),
            serde_json::to_value(&responses).unwrap(),
        );
        if !consumed.is_empty() {
            response.insert("ConsumedCapacity".to_string(), Value::Array(consumed));
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `ListStreams`.
    pub fn list_streams(&self, request: &ListStreamsRequest) -> OpResult {
        if request.limit < 0 || request.limit > 100 {
            return Err(ApiError::validation("limit must be between 1 and 100"));
        }
        if !request.table_name.is_empty() && !self.tables.contains_key(&request.table_name) {
            return Err(ApiError::not_found("table not found"));
        }
        let mut streams: Vec<StreamSummary> = Vec::new();
        for state in self.tables.values() {
            let d = &state.description;
            if !request.table_name.is_empty() && d.table_name != request.table_name {
                continue;
            }
            if d.latest_stream_arn.is_empty() || !stream_enabled(d) {
                continue;
            }
            streams.push(StreamSummary {
                stream_arn: d.latest_stream_arn.clone(),
                stream_label: d.latest_stream_label.clone(),
                table_name: d.table_name.clone(),
            });
        }
        streams.sort_by(|a, b| {
            if a.table_name == b.table_name {
                a.stream_arn.cmp(&b.stream_arn)
            } else {
                a.table_name.cmp(&b.table_name)
            }
        });
        let mut start = 0usize;
        if !request.exclusive_start_stream_arn.is_empty() {
            match streams
                .iter()
                .position(|s| s.stream_arn == request.exclusive_start_stream_arn)
            {
                Some(i) => start = i + 1,
                None => {
                    return Err(ApiError::validation(
                        "exclusive start stream arn does not exist",
                    ))
                }
            }
        }
        let mut end = streams.len();
        if request.limit > 0 && start + (request.limit as usize) < end {
            end = start + request.limit as usize;
        }
        let mut response = Map::new();
        response.insert(
            "Streams".to_string(),
            serde_json::to_value(&streams[start..end]).unwrap(),
        );
        if end < streams.len() {
            response.insert(
                "LastEvaluatedStreamArn".to_string(),
                Value::String(streams[end - 1].stream_arn.clone()),
            );
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `DescribeStream`.
    pub fn describe_stream(&self, request: &DescribeStreamRequest) -> OpResult {
        if request.stream_arn.is_empty() {
            return Err(ApiError::validation("stream arn is required"));
        }
        if request.limit < 0 || request.limit > 100 {
            return Err(ApiError::validation("limit must be between 1 and 100"));
        }
        if !request.exclusive_start_shard_id.is_empty() {
            return Err(ApiError::validation(
                "exclusive start shard id does not exist",
            ));
        }
        let description = self
            .table_for_stream(&request.stream_arn)
            .map(|s| s.description.clone())
            .ok_or_else(|| ApiError::not_found("stream not found"))?;
        let body = stream_description_for_table(&description);
        let mut response = Map::new();
        response.insert(
            "StreamDescription".to_string(),
            serde_json::to_value(&body).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `GetShardIterator`.
    pub fn get_shard_iterator(&self, request: &GetShardIteratorRequest) -> OpResult {
        if request.stream_arn.is_empty() {
            return Err(ApiError::validation("stream arn is required"));
        }
        if request.shard_id.is_empty() {
            return Err(ApiError::validation("shard id is required"));
        }
        match request.shard_iterator_type.as_str() {
            "TRIM_HORIZON" | "LATEST" | "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER" => {}
            "" => return Err(ApiError::validation("shard iterator type is required")),
            _ => return Err(ApiError::validation("unsupported shard iterator type")),
        }
        let needs_seq = matches!(
            request.shard_iterator_type.as_str(),
            "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER"
        );
        if needs_seq && request.sequence_number.is_empty() {
            return Err(ApiError::validation("sequence number is required"));
        }
        if !self.stream_shard_exists(&request.stream_arn, &request.shard_id) {
            return Err(ApiError::not_found("stream shard not found"));
        }
        let mut position = 0i64;
        if request.shard_iterator_type == "LATEST" {
            position = self
                .table_for_stream(&request.stream_arn)
                .map(|s| s.stream_records.len() as i64)
                .unwrap_or(0);
        }
        if needs_seq {
            match self.stream_position_for_sequence(
                &request.stream_arn,
                &request.sequence_number,
                request.shard_iterator_type == "AFTER_SEQUENCE_NUMBER",
            ) {
                Some(p) => position = p,
                None => {
                    return Err(ApiError::new(
                        400,
                        "TrimmedDataAccessException",
                        "sequence number is invalid",
                    ))
                }
            }
        }
        let iterator = encode_iterator(&StreamIterator {
            stream_arn: request.stream_arn.clone(),
            shard_id: request.shard_id.clone(),
            position,
        });
        let mut response = Map::new();
        response.insert("ShardIterator".to_string(), Value::String(iterator));
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `GetRecords`.
    pub fn get_records(&self, request: &GetRecordsRequest) -> OpResult {
        if request.shard_iterator.is_empty() {
            return Err(ApiError::validation("shard iterator is required"));
        }
        if request.limit < 0 || request.limit > 1000 {
            return Err(ApiError::validation("limit must be between 1 and 1000"));
        }
        let iterator = decode_iterator(&request.shard_iterator).map_err(|_| {
            ApiError::new(
                400,
                "TrimmedDataAccessException",
                "shard iterator is invalid",
            )
        })?;
        if !self.stream_shard_exists(&iterator.stream_arn, &iterator.shard_id) {
            return Err(ApiError::not_found("stream shard not found"));
        }
        let records = self.stream_records(&iterator.stream_arn, iterator.position, request.limit);
        let next = encode_iterator(&StreamIterator {
            stream_arn: iterator.stream_arn.clone(),
            shard_id: iterator.shard_id.clone(),
            position: iterator.position + records.len() as i64,
        });
        Ok(encode(&crate::responses::GetRecordsResponse {
            next_shard_iterator: next,
            records,
        }))
    }

    // --- stream helpers ---------------------------------------------------

    fn table_for_stream(&self, stream_arn: &str) -> Option<&TableState> {
        self.tables.values().find(|state| {
            state.description.latest_stream_arn == stream_arn && stream_enabled(&state.description)
        })
    }

    fn stream_shard_exists(&self, stream_arn: &str, shard_id: &str) -> bool {
        // The single shard is always `shardId-000000000000`.
        self.table_for_stream(stream_arn).is_some() && shard_id == "shardId-000000000000"
    }

    fn stream_records(
        &self,
        stream_arn: &str,
        position: i64,
        limit: i64,
    ) -> Vec<crate::model::StreamRecord> {
        let Some(state) = self.table_for_stream(stream_arn) else {
            return Vec::new();
        };
        let len = state.stream_records.len() as i64;
        if position >= len {
            return Vec::new();
        }
        let start = position.max(0) as usize;
        let effective_limit = if limit <= 0 || limit > 1000 {
            1000
        } else {
            limit
        };
        let end = ((start as i64 + effective_limit).min(len)) as usize;
        state.stream_records[start..end].to_vec()
    }

    fn stream_position_for_sequence(
        &self,
        stream_arn: &str,
        sequence_number: &str,
        after: bool,
    ) -> Option<i64> {
        let state = self.table_for_stream(stream_arn)?;
        for (i, record) in state.stream_records.iter().enumerate() {
            if record.dynamodb.sequence_number == sequence_number {
                return Some(if after { i as i64 + 1 } else { i as i64 });
            }
        }
        None
    }

    // --- TTL --------------------------------------------------------------

    /// `DescribeTimeToLive`.
    pub fn describe_time_to_live(&self, table_name: &str) -> OpResult {
        if table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let description = ttl_description(&state.description);
        let mut response = Map::new();
        response.insert(
            "TimeToLiveDescription".to_string(),
            serde_json::to_value(&description).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `UpdateTimeToLive`.
    pub fn update_time_to_live(&mut self, request: &UpdateTimeToLiveRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let spec = &request.time_to_live_specification;
        if spec.enabled && spec.attribute_name.is_empty() {
            return Err(ApiError::validation(
                "ttl attribute name is required when ttl is enabled",
            ));
        }
        let state = self
            .tables
            .get_mut(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let previous = state.description.time_to_live_description.clone();
        state.description.time_to_live_description = Some(TimeToLiveDescription {
            attribute_name: spec.attribute_name.clone(),
            time_to_live_status: if spec.enabled { "ENABLED" } else { "DISABLED" }.to_string(),
        });
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist() {
            self.tables
                .get_mut(&request.table_name)
                .unwrap()
                .description
                .time_to_live_description = previous;
            return Err(err);
        }
        let mut response = Map::new();
        response.insert(
            "TimeToLiveSpecification".to_string(),
            serde_json::to_value(spec).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// Removes expired TTL items across all tables and persists if anything
    /// changed. Mirrors `expireTTLItems` (called before each operation by the
    /// HTTP layer). `now_unix` is the comparison time.
    pub fn expire_ttl_items(&mut self, now_unix: i64) -> Result<(), ApiError> {
        let mut changed_tables: Vec<(String, Vec<String>)> = Vec::new();
        let mut new_hints: Vec<(String, TtlHint)> = Vec::new();
        let now_str = now_unix.to_string();
        for (name, state) in &self.tables {
            let ttl = ttl_description(&state.description);
            if ttl.time_to_live_status != "ENABLED" || ttl.attribute_name.is_empty() {
                continue;
            }
            // Nothing can be expired while the smallest TTL value is > now:
            // skip the sweep (it walked every item on every request).
            if let Some(hint) = &state.ttl_hint {
                if hint.attribute == ttl.attribute_name
                    && hint.min.as_deref().is_none_or(|m| {
                        crate::number::compare_number_strings(m, &now_str)
                            == std::cmp::Ordering::Greater
                    })
                {
                    continue;
                }
            }
            let mut hint = TtlHint {
                attribute: ttl.attribute_name.clone(),
                min: None,
            };
            let mut expired: Vec<String> = Vec::new();
            for (key, item) in &state.items {
                if ttl_item_expired(item, &ttl.attribute_name, now_unix) {
                    expired.push(key.clone());
                } else {
                    hint.lower_to(item);
                }
            }
            new_hints.push((name.clone(), hint));
            if !expired.is_empty() {
                changed_tables.push((name.clone(), expired));
            }
        }
        // Valid whether or not the removal below persists: a rollback
        // re-inserts items through `update_index_item_counts`, which drops
        // the hint again.
        for (name, hint) in new_hints {
            if let Some(state) = self.tables.get_mut(&name) {
                state.ttl_hint = Some(hint);
            }
        }
        if changed_tables.is_empty() {
            return Ok(());
        }
        // Back up for rollback.
        let mut backups: Vec<(String, String, Item)> = Vec::new();
        for (table, keys) in &changed_tables {
            for key in keys {
                self.note_item_write(table, key);
            }
            let state = self.tables.get_mut(table).unwrap();
            for key in keys {
                if let Some(item) = state.items.remove(key) {
                    adjust_index_item_counts(state, Some(&item), None);
                    backups.push((table.clone(), key.clone(), item));
                }
            }
            state.description.item_count = state.items.len() as i64;
        }
        for (table, _) in &changed_tables {
            self.dirty_tables.insert(table.clone());
        }
        if let Err(err) = self.persist_items() {
            for (table, key, item) in backups {
                if let Some(state) = self.tables.get_mut(&table) {
                    state.items.insert(key, item);
                }
            }
            for (table, _) in &changed_tables {
                if let Some(state) = self.tables.get_mut(table) {
                    state.description.item_count = state.items.len() as i64;
                    update_index_item_counts(state);
                }
            }
            return Err(err);
        }
        Ok(())
    }

    // --- continuous backups ----------------------------------------------

    /// `DescribeContinuousBackups`.
    pub fn describe_continuous_backups(&self, table_name: &str) -> OpResult {
        if table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let description = continuous_backups_for_state(state.continuous_backups.as_ref());
        let mut response = Map::new();
        response.insert(
            "ContinuousBackupsDescription".to_string(),
            serde_json::to_value(&description).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `UpdateContinuousBackups`.
    pub fn update_continuous_backups(
        &mut self,
        request: &UpdateContinuousBackupsRequest,
    ) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let status = if request
            .point_in_time_recovery_specification
            .point_in_time_recovery_enabled
        {
            "ENABLED"
        } else {
            "DISABLED"
        };
        let description = ContinuousBackupsDescription {
            continuous_backups_status: "ENABLED".to_string(),
            point_in_time_recovery_description: PointInTimeRecoveryDescription {
                point_in_time_recovery_status: status.to_string(),
            },
        };
        let state = self
            .tables
            .get_mut(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let previous = state.continuous_backups.clone();
        state.continuous_backups = Some(description.clone());
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist() {
            self.tables
                .get_mut(&request.table_name)
                .unwrap()
                .continuous_backups = previous;
            return Err(err);
        }
        let mut response = Map::new();
        response.insert(
            "ContinuousBackupsDescription".to_string(),
            serde_json::to_value(&description).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    // --- backups ----------------------------------------------------------

    /// `CreateBackup`.
    pub fn create_backup(&mut self, request: &CreateBackupRequest) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if request.backup_name.is_empty() {
            return Err(ApiError::validation("backup name is required"));
        }
        let state = self
            .tables
            .get(&request.table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        let created_at = self.now_unix();
        let description =
            backup_description_for_table(&state.description, &request.backup_name, created_at);
        let arn = description.backup_details.backup_arn.clone();
        if self.backups.contains_key(&arn) {
            return Err(ApiError::new(
                400,
                "BackupInUseException",
                "backup already exists",
            ));
        }
        let table_desc = state.description.clone();
        let items = state.items.clone();
        self.backups.insert(arn.clone(), description.clone());
        self.backup_tables.insert(arn.clone(), table_desc);
        self.backup_items.insert(arn.clone(), items);
        if let Err(err) = self.persist() {
            self.backups.remove(&arn);
            self.backup_tables.remove(&arn);
            self.backup_items.remove(&arn);
            return Err(err);
        }
        let mut response = Map::new();
        response.insert(
            "BackupDetails".to_string(),
            serde_json::to_value(&description.backup_details).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `DescribeBackup`.
    pub fn describe_backup(&self, request: &BackupArnRequest) -> OpResult {
        if request.backup_arn.is_empty() {
            return Err(ApiError::validation("backup arn is required"));
        }
        let description = self
            .backups
            .get(&request.backup_arn)
            .ok_or_else(|| ApiError::new(400, "BackupNotFoundException", "backup not found"))?;
        let mut response = Map::new();
        response.insert(
            "BackupDescription".to_string(),
            serde_json::to_value(description).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `ListBackups`.
    pub fn list_backups(&self, request: &ListBackupsRequest) -> OpResult {
        if request.limit < 0 || request.limit > 100 {
            return Err(ApiError::validation("limit must be between 1 and 100"));
        }
        let mut summaries: Vec<BackupSummary> = self
            .backups
            .values()
            .filter(|d| {
                request.table_name.is_empty()
                    || d.source_table_details.table_name == request.table_name
            })
            .map(backup_summary_for_description)
            .collect();
        summaries.sort_by(|a, b| {
            if a.table_name == b.table_name {
                a.backup_arn.cmp(&b.backup_arn)
            } else {
                a.table_name.cmp(&b.table_name)
            }
        });
        let mut start = 0usize;
        if !request.exclusive_start_backup_arn.is_empty() {
            match summaries
                .iter()
                .position(|s| s.backup_arn == request.exclusive_start_backup_arn)
            {
                Some(i) => start = i + 1,
                None => {
                    return Err(ApiError::validation(
                        "exclusive start backup arn does not exist",
                    ))
                }
            }
        }
        let mut end = summaries.len();
        if request.limit > 0 && start + (request.limit as usize) < end {
            end = start + request.limit as usize;
        }
        let mut response = Map::new();
        response.insert(
            "BackupSummaries".to_string(),
            serde_json::to_value(&summaries[start..end]).unwrap(),
        );
        if end < summaries.len() {
            response.insert(
                "LastEvaluatedBackupArn".to_string(),
                Value::String(summaries[end - 1].backup_arn.clone()),
            );
        }
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `DeleteBackup`.
    pub fn delete_backup(&mut self, request: &BackupArnRequest) -> OpResult {
        if request.backup_arn.is_empty() {
            return Err(ApiError::validation("backup arn is required"));
        }
        let arn = &request.backup_arn;
        let Some(description) = self.backups.get(arn).cloned() else {
            return Err(ApiError::new(
                400,
                "BackupNotFoundException",
                "backup not found",
            ));
        };
        let table_backup = self.backup_tables.remove(arn);
        let items_backup = self.backup_items.remove(arn);
        self.backups.remove(arn);
        if let Err(err) = self.persist() {
            self.backups.insert(arn.clone(), description.clone());
            if let Some(t) = table_backup {
                self.backup_tables.insert(arn.clone(), t);
            }
            if let Some(it) = items_backup {
                self.backup_items.insert(arn.clone(), it);
            }
            return Err(err);
        }
        let mut response = Map::new();
        response.insert(
            "BackupDescription".to_string(),
            serde_json::to_value(&description).unwrap(),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `RestoreTableFromBackup`.
    pub fn restore_table_from_backup(
        &mut self,
        request: &RestoreTableFromBackupRequest,
    ) -> OpResult {
        if request.backup_arn.is_empty() {
            return Err(ApiError::validation("backup arn is required"));
        }
        if request.target_table_name.is_empty() {
            return Err(ApiError::validation("target table name is required"));
        }
        let Some(backup) = self.backups.get(&request.backup_arn).cloned() else {
            return Err(ApiError::new(
                400,
                "BackupNotFoundException",
                "backup not found",
            ));
        };
        if self.tables.contains_key(&request.target_table_name) {
            return Err(ApiError::in_use("table already exists"));
        }
        if self.tables.len() as i64 >= self.config.max_tables() {
            return Err(ApiError::new(
                400,
                "LimitExceededException",
                "table limit exceeded",
            ));
        }
        let created_at = self.now_unix();
        let description =
            self.restored_table_description(&request.target_table_name, &backup, created_at);
        let items = self
            .backup_items
            .get(&request.backup_arn)
            .cloned()
            .unwrap_or_default();
        let mut state = TableState::new(description);
        state.items = items;
        state.description.item_count = state.items.len() as i64;
        update_index_item_counts(&mut state);
        let committed = state.description.clone();
        self.tables.insert(request.target_table_name.clone(), state);
        self.dirty_tables.insert(request.target_table_name.clone());
        if let Err(err) = self.persist() {
            self.tables.remove(&request.target_table_name);
            self.dirty_tables.remove(&request.target_table_name);
            return Err(err);
        }
        Ok(encode(&TableDescriptionResponse {
            table_description: committed,
        }))
    }

    fn restored_table_description(
        &self,
        target_table_name: &str,
        backup: &BackupDescription,
        created_at: i64,
    ) -> TableDescription {
        let region = self.config.region().to_string();
        let mut description = match self.backup_tables.get(&backup.backup_details.backup_arn) {
            Some(desc) => desc.clone(),
            None => TableDescription {
                attribute_definitions: backup.source_table_details.attribute_definitions.clone(),
                billing_mode_summary: Some(BillingModeSummary {
                    billing_mode: if backup.source_table_details.billing_mode.is_empty() {
                        "PAY_PER_REQUEST".to_string()
                    } else {
                        backup.source_table_details.billing_mode.clone()
                    },
                }),
                creation_date_time: 0,
                global_secondary_indexes: Vec::new(),
                item_count: 0,
                key_schema: backup.source_table_details.key_schema.clone(),
                latest_stream_arn: String::new(),
                latest_stream_label: String::new(),
                local_secondary_indexes: Vec::new(),
                stream_specification: None,
                table_arn: String::new(),
                table_name: String::new(),
                table_size_bytes: 0,
                table_status: String::new(),
                time_to_live_description: None,
                global_table_version: String::new(),
                replicas: Vec::new(),
            },
        };
        let new_arn = format!("arn:aws:dynamodb:{region}:{ACCOUNT_ID}:table/{target_table_name}");
        description.creation_date_time = created_at;
        description.item_count = self
            .backup_items
            .get(&backup.backup_details.backup_arn)
            .map(|i| i.len() as i64)
            .unwrap_or(0);
        description.latest_stream_arn = String::new();
        description.latest_stream_label = String::new();
        description.stream_specification = None;
        description.table_arn = new_arn.clone();
        description.table_name = target_table_name.to_string();
        description.table_size_bytes = backup.backup_details.backup_size_bytes;
        description.table_status = "ACTIVE".to_string();
        for gsi in &mut description.global_secondary_indexes {
            gsi.index_arn = format!("{new_arn}/index/{}", gsi.index_name);
        }
        for lsi in &mut description.local_secondary_indexes {
            lsi.index_arn = format!("{new_arn}/index/{}", lsi.index_name);
        }
        description
    }

    // --- tags & resource policy -------------------------------------------

    fn table_for_arn(&self, arn: &str) -> Option<&str> {
        self.tables
            .iter()
            .find(|(_, s)| s.description.table_arn == arn)
            .map(|(name, _)| name.as_str())
    }

    /// `TagResource`.
    pub fn tag_resource(&mut self, request: &TagResourceRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        if request.tags.is_empty() {
            return Err(ApiError::validation("tags are required"));
        }
        let Some(name) = self
            .table_for_arn(&request.resource_arn)
            .map(str::to_string)
        else {
            return Err(ApiError::not_found("resource not found"));
        };
        let req_tags: Vec<(String, String)> = request
            .tags
            .iter()
            .map(|t| (t.key.clone(), t.value.clone()))
            .collect();
        self.authorize_table_op(&name, "dynamodb:TagResource", |_, ctx| {
            let mut next = ctx.clone().with_request_tags(&req_tags);
            std::mem::swap(ctx, &mut next);
        })?;
        let state = self.tables.get(&name).unwrap();
        let mut projected = state.tags.clone();
        for tag in &request.tags {
            if tag.key.is_empty() {
                return Err(ApiError::validation("tag key is required"));
            }
            projected.insert(tag.key.clone(), tag.value.clone());
        }
        if projected.len() > 50 {
            return Err(ApiError::new(
                400,
                "LimitExceededException",
                "tag limit exceeded",
            ));
        }
        let previous = state.tags.clone();
        self.tables.get_mut(&name).unwrap().tags = projected;
        self.dirty_tables.insert(name.clone());
        if let Err(err) = self.persist() {
            self.tables.get_mut(&name).unwrap().tags = previous;
            return Err(err);
        }
        Ok(crate::wire_json::to_vec(&Value::Object(Map::new())))
    }

    /// `ListTagsOfResource`.
    pub fn list_tags_of_resource(&self, request: &ListTagsOfResourceRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        if !request.next_token.is_empty() {
            return Err(ApiError::validation("next token is invalid"));
        }
        let Some(name) = self.table_for_arn(&request.resource_arn) else {
            return Err(ApiError::not_found("resource not found"));
        };
        self.authorize_table_op(name, "dynamodb:ListTagsOfResource", |_, _| {})?;
        let state = &self.tables[name];
        // BTreeMap iteration is already key-sorted, matching legacy explicit sort.
        let tags: Vec<Tag> = state
            .tags
            .iter()
            .map(|(k, v)| Tag {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        let mut response = Map::new();
        response.insert("Tags".to_string(), serde_json::to_value(&tags).unwrap());
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `UntagResource`.
    pub fn untag_resource(&mut self, request: &UntagResourceRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        if request.tag_keys.is_empty() {
            return Err(ApiError::validation("tag keys are required"));
        }
        let Some(name) = self
            .table_for_arn(&request.resource_arn)
            .map(str::to_string)
        else {
            return Err(ApiError::not_found("resource not found"));
        };
        self.authorize_table_op(&name, "dynamodb:UntagResource", |_, ctx| {
            let mut next = ctx.clone().with_tag_keys(request.tag_keys.clone());
            std::mem::swap(ctx, &mut next);
        })?;
        let previous = self.tables[&name].tags.clone();
        let state = self.tables.get_mut(&name).unwrap();
        for key in &request.tag_keys {
            state.tags.remove(key);
        }
        self.dirty_tables.insert(name.clone());
        if let Err(err) = self.persist() {
            self.tables.get_mut(&name).unwrap().tags = previous;
            return Err(err);
        }
        Ok(crate::wire_json::to_vec(&Value::Object(Map::new())))
    }

    /// `PutResourcePolicy`.
    pub fn put_resource_policy(&mut self, request: &PutResourcePolicyRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        if request.policy.trim().is_empty() {
            return Err(ApiError::validation("policy is required"));
        }
        if serde_json::from_str::<serde_json::Value>(&request.policy).is_err() {
            return Err(ApiError::validation("policy must be valid JSON"));
        }
        let Some(name) = self
            .table_for_arn(&request.resource_arn)
            .map(str::to_string)
        else {
            return Err(ApiError::not_found("resource not found"));
        };
        self.authorize_table_op(&name, "dynamodb:PutResourcePolicy", |_, ctx| {
            ctx.is_policy_management = true;
        })?;
        let prev_policy = self.tables[&name].resource_policy.clone();
        let prev_rev = self.tables[&name].resource_policy_revision.clone();
        let revision = resource_policy_revision(&request.policy);
        let state = self.tables.get_mut(&name).unwrap();
        state.resource_policy = request.policy.clone();
        state.resource_policy_revision = revision.clone();
        self.dirty_tables.insert(name.clone());
        if let Err(err) = self.persist() {
            let state = self.tables.get_mut(&name).unwrap();
            state.resource_policy = prev_policy;
            state.resource_policy_revision = prev_rev;
            return Err(err);
        }
        let mut response = Map::new();
        response.insert("RevisionId".to_string(), Value::String(revision));
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `GetResourcePolicy`.
    pub fn get_resource_policy(&self, request: &ResourceArnRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        let Some(name) = self.table_for_arn(&request.resource_arn) else {
            return Err(ApiError::not_found("resource not found"));
        };
        self.authorize_table_op(name, "dynamodb:GetResourcePolicy", |_, ctx| {
            ctx.is_policy_management = true;
        })?;
        let state = &self.tables[name];
        if state.resource_policy.is_empty() {
            return Err(ApiError::new(
                400,
                "PolicyNotFoundException",
                "resource policy not found",
            ));
        }
        let mut response = Map::new();
        response.insert(
            "Policy".to_string(),
            Value::String(state.resource_policy.clone()),
        );
        response.insert(
            "RevisionId".to_string(),
            Value::String(state.resource_policy_revision.clone()),
        );
        Ok(crate::wire_json::to_vec(&Value::Object(response)))
    }

    /// `DeleteResourcePolicy`.
    pub fn delete_resource_policy(&mut self, request: &ResourceArnRequest) -> OpResult {
        if request.resource_arn.is_empty() {
            return Err(ApiError::validation("resource arn is required"));
        }
        let Some(name) = self
            .table_for_arn(&request.resource_arn)
            .map(str::to_string)
        else {
            return Err(ApiError::not_found("resource not found"));
        };
        self.authorize_table_op(&name, "dynamodb:DeleteResourcePolicy", |_, ctx| {
            ctx.is_policy_management = true;
        })?;
        let prev_policy = self.tables[&name].resource_policy.clone();
        let prev_rev = self.tables[&name].resource_policy_revision.clone();
        let state = self.tables.get_mut(&name).unwrap();
        state.resource_policy = String::new();
        state.resource_policy_revision = String::new();
        self.dirty_tables.insert(name.clone());
        if let Err(err) = self.persist() {
            let state = self.tables.get_mut(&name).unwrap();
            state.resource_policy = prev_policy;
            state.resource_policy_revision = prev_rev;
            return Err(err);
        }
        Ok(crate::wire_json::to_vec(&Value::Object(Map::new())))
    }

    fn authorize_partiql_select(
        &self,
        statement: &crate::partiql::PartiQLSelect,
    ) -> Result<(), ApiError> {
        self.authorize_table_op(
            &statement.table_name,
            "dynamodb:PartiQLSelect",
            |st, ctx| {
                let hash_attr = crate::validation::table_hash_key(&st.description.key_schema);
                let lk = statement
                    .conditions
                    .iter()
                    .find(|c| c.attribute == hash_attr)
                    .and_then(|c| crate::iam::scalar_key_string(&c.value));
                if let Some(key) = lk {
                    ctx.set_key("dynamodb:LeadingKeys", vec![key]);
                } else {
                    ctx.mark_unbounded("dynamodb:LeadingKeys");
                }
                if statement.projections.is_empty() {
                    ctx.mark_unbounded("dynamodb:Attributes");
                    ctx.set_key("dynamodb:Select", vec!["ALL_ATTRIBUTES".to_string()]);
                } else {
                    ctx.set_key("dynamodb:Attributes", statement.projections.clone());
                    ctx.set_key("dynamodb:Select", vec!["SPECIFIC_ATTRIBUTES".to_string()]);
                }
            },
        )
    }

    // --- global tables (v1 2017.11.29) ------------------------------------

    fn global_table_arn(&self, name: &str) -> String {
        format!("arn:aws:dynamodb::{ACCOUNT_ID}:global-table/{name}")
    }

    fn default_replica_settings(
        &self,
        table_name: &str,
        region_name: &str,
    ) -> crate::global_tables::ReplicaSettingsDescription {
        let billing = self
            .tables
            .get(table_name)
            .and_then(|s| s.description.billing_mode_summary.clone())
            .or_else(|| {
                Some(BillingModeSummary {
                    billing_mode: "PAY_PER_REQUEST".to_string(),
                })
            });
        crate::global_tables::ReplicaSettingsDescription {
            region_name: region_name.to_string(),
            replica_status: "ACTIVE".to_string(),
            replica_billing_mode_summary: billing,
            ..Default::default()
        }
    }

    /// `CreateGlobalTable`.
    pub fn create_global_table(
        &mut self,
        request: &crate::global_tables::CreateGlobalTableRequest,
    ) -> OpResult {
        if request.global_table_name.trim().is_empty() {
            return Err(ApiError::validation("global table name is required"));
        }
        if request.replication_group.is_empty() {
            return Err(ApiError::validation("replication group is required"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for replica in &request.replication_group {
            if replica.region_name.trim().is_empty() {
                return Err(ApiError::validation("replica region name is required"));
            }
            if !seen.insert(replica.region_name.clone()) {
                return Err(ApiError::validation(
                    "replication group regions must be unique",
                ));
            }
        }
        if self.global_tables.contains_key(&request.global_table_name) {
            return Err(ApiError::new(
                400,
                "GlobalTableAlreadyExistsException",
                "global table already exists",
            ));
        }
        if !self.tables.contains_key(&request.global_table_name) {
            return Err(ApiError::new(
                400,
                "TableNotFoundException",
                "table not found",
            ));
        }
        self.authorize_table_op(
            &request.global_table_name,
            "dynamodb:CreateGlobalTable",
            |_, _| {},
        )?;

        let description = crate::global_tables::GlobalTableDescription {
            creation_date_time: self.now_unix(),
            global_table_arn: self.global_table_arn(&request.global_table_name),
            global_table_name: request.global_table_name.clone(),
            global_table_status: "ACTIVE".to_string(),
            replication_group: request.replication_group.clone(),
        };
        let mut replica_settings = BTreeMap::new();
        for replica in &request.replication_group {
            replica_settings.insert(
                replica.region_name.clone(),
                self.default_replica_settings(&request.global_table_name, &replica.region_name),
            );
        }
        self.global_tables.insert(
            request.global_table_name.clone(),
            crate::global_tables::GlobalTableRecord {
                description: description.clone(),
                replica_settings,
            },
        );
        if let Err(err) = self.persist() {
            self.global_tables.remove(&request.global_table_name);
            return Err(err);
        }
        Ok(encode(
            &crate::global_tables::GlobalTableDescriptionResponse {
                global_table_description: description,
            },
        ))
    }

    /// `DescribeGlobalTable`.
    pub fn describe_global_table(
        &self,
        request: &crate::global_tables::GlobalTableNameRequest,
    ) -> OpResult {
        if request.global_table_name.trim().is_empty() {
            return Err(ApiError::validation("global table name is required"));
        }
        let Some(rec) = self.global_tables.get(&request.global_table_name) else {
            return Err(ApiError::new(
                400,
                "GlobalTableNotFoundException",
                "global table not found",
            ));
        };
        Ok(encode(
            &crate::global_tables::GlobalTableDescriptionResponse {
                global_table_description: rec.description.clone(),
            },
        ))
    }

    /// `ListGlobalTables`.
    pub fn list_global_tables(
        &self,
        request: &crate::global_tables::ListGlobalTablesRequest,
    ) -> OpResult {
        if request.limit < 0 || request.limit > 100 {
            return Err(ApiError::validation("limit must be between 1 and 100"));
        }
        let filtered: Vec<crate::global_tables::GlobalTableSummary> = self
            .global_tables
            .values()
            .filter(|rec| {
                request.region_name.is_empty()
                    || rec
                        .description
                        .replication_group
                        .iter()
                        .any(|r| r.region_name == request.region_name)
            })
            .map(|rec| crate::global_tables::GlobalTableSummary {
                global_table_name: rec.description.global_table_name.clone(),
                replication_group: rec.description.replication_group.clone(),
            })
            .collect();
        let mut start = 0usize;
        if !request.exclusive_start_global_table_name.is_empty() {
            match filtered
                .iter()
                .position(|g| g.global_table_name == request.exclusive_start_global_table_name)
            {
                Some(i) => start = i + 1,
                None => {
                    return Err(ApiError::validation(
                        "exclusive start global table name does not exist",
                    ))
                }
            }
        }
        let mut end = filtered.len();
        if request.limit > 0 && start + (request.limit as usize) < end {
            end = start + request.limit as usize;
        }
        let last = if end < filtered.len() {
            Some(filtered[end - 1].global_table_name.clone())
        } else {
            None
        };
        Ok(encode(&crate::global_tables::ListGlobalTablesResponse {
            global_tables: filtered[start..end].to_vec(),
            last_evaluated_global_table_name: last,
        }))
    }

    /// `UpdateGlobalTable`.
    pub fn update_global_table(
        &mut self,
        request: &crate::global_tables::UpdateGlobalTableRequest,
    ) -> OpResult {
        if request.global_table_name.trim().is_empty() {
            return Err(ApiError::validation("global table name is required"));
        }
        if request.replica_updates.is_empty() {
            return Err(ApiError::validation("replica updates are required"));
        }
        let Some(previous) = self.global_tables.get(&request.global_table_name).cloned() else {
            return Err(ApiError::new(
                400,
                "GlobalTableNotFoundException",
                "global table not found",
            ));
        };
        let mut next = previous.clone();
        for upd in &request.replica_updates {
            if upd.create.is_some() == upd.delete.is_some() {
                return Err(ApiError::validation(
                    "each replica update must contain exactly one action",
                ));
            }
            if let Some(create) = &upd.create {
                if create.region_name.trim().is_empty() {
                    return Err(ApiError::validation("replica region name is required"));
                }
                if next
                    .description
                    .replication_group
                    .iter()
                    .any(|r| r.region_name == create.region_name)
                {
                    return Err(ApiError::new(
                        400,
                        "ReplicaAlreadyExistsException",
                        "replica already exists",
                    ));
                }
                next.description
                    .replication_group
                    .push(crate::global_tables::Replica {
                        region_name: create.region_name.clone(),
                    });
                next.replica_settings.insert(
                    create.region_name.clone(),
                    self.default_replica_settings(&request.global_table_name, &create.region_name),
                );
            }
            if let Some(delete) = &upd.delete {
                if delete.region_name.trim().is_empty() {
                    return Err(ApiError::validation("replica region name is required"));
                }
                let Some(pos) = next
                    .description
                    .replication_group
                    .iter()
                    .position(|r| r.region_name == delete.region_name)
                else {
                    return Err(ApiError::new(
                        400,
                        "ReplicaNotFoundException",
                        "replica not found",
                    ));
                };
                next.description.replication_group.remove(pos);
                next.replica_settings.remove(&delete.region_name);
            }
        }
        let committed_desc = next.description.clone();
        self.global_tables
            .insert(request.global_table_name.clone(), next);
        if let Err(err) = self.persist() {
            self.global_tables
                .insert(request.global_table_name.clone(), previous);
            return Err(err);
        }
        Ok(encode(
            &crate::global_tables::GlobalTableDescriptionResponse {
                global_table_description: committed_desc,
            },
        ))
    }

    /// `DescribeGlobalTableSettings`.
    pub fn describe_global_table_settings(
        &self,
        request: &crate::global_tables::GlobalTableNameRequest,
    ) -> OpResult {
        if request.global_table_name.trim().is_empty() {
            return Err(ApiError::validation("global table name is required"));
        }
        let Some(rec) = self.global_tables.get(&request.global_table_name) else {
            return Err(ApiError::new(
                400,
                "GlobalTableNotFoundException",
                "global table not found",
            ));
        };
        let replica_settings: Vec<crate::global_tables::ReplicaSettingsDescription> = rec
            .description
            .replication_group
            .iter()
            .map(|r| {
                rec.replica_settings
                    .get(&r.region_name)
                    .cloned()
                    .unwrap_or_else(|| {
                        self.default_replica_settings(&request.global_table_name, &r.region_name)
                    })
            })
            .collect();
        Ok(encode(&crate::global_tables::GlobalTableSettingsResponse {
            global_table_name: rec.description.global_table_name.clone(),
            replica_settings,
        }))
    }

    /// `UpdateGlobalTableSettings`.
    pub fn update_global_table_settings(
        &mut self,
        request: &crate::global_tables::UpdateGlobalTableSettingsRequest,
    ) -> OpResult {
        if request.global_table_name.trim().is_empty() {
            return Err(ApiError::validation("global table name is required"));
        }
        if !request.global_table_billing_mode.is_empty()
            && !matches!(
                request.global_table_billing_mode.as_str(),
                "PROVISIONED" | "PAY_PER_REQUEST"
            )
        {
            return Err(ApiError::validation(
                "billing mode must be PAY_PER_REQUEST or PROVISIONED",
            ));
        }
        if let Some(wcu) = request.global_table_provisioned_write_capacity_units {
            if wcu < 1 {
                return Err(ApiError::validation(
                    "provisioned write capacity units must be at least 1",
                ));
            }
        }
        let Some(previous) = self.global_tables.get(&request.global_table_name).cloned() else {
            return Err(ApiError::new(
                400,
                "GlobalTableNotFoundException",
                "global table not found",
            ));
        };
        let mut next = previous.clone();
        for replica in &next.description.replication_group {
            next.replica_settings
                .entry(replica.region_name.clone())
                .or_insert_with(|| {
                    self.default_replica_settings(&request.global_table_name, &replica.region_name)
                });
        }
        for settings in next.replica_settings.values_mut() {
            if !request.global_table_billing_mode.is_empty() {
                settings.replica_billing_mode_summary = Some(BillingModeSummary {
                    billing_mode: request.global_table_billing_mode.clone(),
                });
            }
            if let Some(wcu) = request.global_table_provisioned_write_capacity_units {
                settings.replica_provisioned_write_capacity_units = Some(wcu);
            }
            if let Some(upd) =
                &request.global_table_provisioned_write_capacity_auto_scaling_settings_update
            {
                settings.replica_provisioned_write_capacity_auto_scaling_settings =
                    Some(crate::global_tables::apply_autoscaling_update(
                        settings
                            .replica_provisioned_write_capacity_auto_scaling_settings
                            .as_ref(),
                        upd,
                    )?);
            }
            for gsi_upd in &request.global_table_global_secondary_index_settings_update {
                if gsi_upd.index_name.is_empty() {
                    return Err(ApiError::validation("index name is required"));
                }
                if let Some(wcu) = gsi_upd.provisioned_write_capacity_units {
                    if wcu < 1 {
                        return Err(ApiError::validation(
                            "provisioned write capacity units must be at least 1",
                        ));
                    }
                }
                let entry = upsert_replica_gsi_settings(settings, &gsi_upd.index_name);
                if let Some(wcu) = gsi_upd.provisioned_write_capacity_units {
                    entry.provisioned_write_capacity_units = Some(wcu);
                }
                if let Some(as_upd) =
                    &gsi_upd.provisioned_write_capacity_auto_scaling_settings_update
                {
                    entry.provisioned_write_capacity_auto_scaling_settings =
                        Some(crate::global_tables::apply_autoscaling_update(
                            entry
                                .provisioned_write_capacity_auto_scaling_settings
                                .as_ref(),
                            as_upd,
                        )?);
                }
            }
        }
        for r_upd in &request.replica_settings_update {
            let Some(settings) = next.replica_settings.get_mut(&r_upd.region_name) else {
                return Err(ApiError::new(
                    400,
                    "ReplicaNotFoundException",
                    "replica not found",
                ));
            };
            if let Some(rcu) = r_upd.replica_provisioned_read_capacity_units {
                if rcu < 1 {
                    return Err(ApiError::validation(
                        "provisioned read capacity units must be at least 1",
                    ));
                }
                settings.replica_provisioned_read_capacity_units = Some(rcu);
            }
            if let Some(as_upd) =
                &r_upd.replica_provisioned_read_capacity_auto_scaling_settings_update
            {
                settings.replica_provisioned_read_capacity_auto_scaling_settings =
                    Some(crate::global_tables::apply_autoscaling_update(
                        settings
                            .replica_provisioned_read_capacity_auto_scaling_settings
                            .as_ref(),
                        as_upd,
                    )?);
            }
            for gsi_upd in &r_upd.replica_global_secondary_index_settings_update {
                if gsi_upd.index_name.is_empty() {
                    return Err(ApiError::validation("index name is required"));
                }
                if let Some(rcu) = gsi_upd.provisioned_read_capacity_units {
                    if rcu < 1 {
                        return Err(ApiError::validation(
                            "provisioned read capacity units must be at least 1",
                        ));
                    }
                }
                let entry = upsert_replica_gsi_settings(settings, &gsi_upd.index_name);
                if let Some(rcu) = gsi_upd.provisioned_read_capacity_units {
                    entry.provisioned_read_capacity_units = Some(rcu);
                }
                if let Some(as_upd) =
                    &gsi_upd.provisioned_read_capacity_auto_scaling_settings_update
                {
                    entry.provisioned_read_capacity_auto_scaling_settings =
                        Some(crate::global_tables::apply_autoscaling_update(
                            entry
                                .provisioned_read_capacity_auto_scaling_settings
                                .as_ref(),
                            as_upd,
                        )?);
                }
            }
        }
        let response_settings: Vec<crate::global_tables::ReplicaSettingsDescription> = next
            .description
            .replication_group
            .iter()
            .filter_map(|r| next.replica_settings.get(&r.region_name).cloned())
            .collect();
        self.global_tables
            .insert(request.global_table_name.clone(), next);
        if let Err(err) = self.persist() {
            self.global_tables
                .insert(request.global_table_name.clone(), previous);
            return Err(err);
        }
        Ok(encode(&crate::global_tables::GlobalTableSettingsResponse {
            global_table_name: request.global_table_name.clone(),
            replica_settings: response_settings,
        }))
    }

    // --- table replica autoscaling ----------------------------------------

    /// `DescribeTableReplicaAutoScaling`.
    pub fn describe_table_replica_auto_scaling(&self, table_name: &str) -> OpResult {
        if table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        let state = self
            .tables
            .get(table_name)
            .ok_or_else(|| ApiError::not_found("table not found"))?;
        self.authorize_table_op(
            table_name,
            "dynamodb:DescribeTableReplicaAutoScaling",
            |_, _| {},
        )?;
        let desc = crate::global_tables::build_table_autoscaling_description(
            &state.description,
            self.config.region(),
            state.auto_scaling.as_ref(),
        );
        Ok(encode(
            &crate::global_tables::TableAutoScalingDescriptionResponse {
                table_auto_scaling_description: desc,
            },
        ))
    }

    /// `UpdateTableReplicaAutoScaling`.
    pub fn update_table_replica_auto_scaling(
        &mut self,
        request: &crate::global_tables::UpdateTableReplicaAutoScalingRequest,
    ) -> OpResult {
        if request.table_name.is_empty() {
            return Err(ApiError::validation("table name is required"));
        }
        if !self.tables.contains_key(&request.table_name) {
            return Err(ApiError::not_found("table not found"));
        }
        self.authorize_table_op(
            &request.table_name,
            "dynamodb:UpdateTableReplicaAutoScaling",
            |_, _| {},
        )?;
        let state = self.tables.get(&request.table_name).unwrap();
        let home_region = self.config.region().to_string();
        let valid_regions =
            crate::global_tables::table_replica_regions(&state.description, &home_region);
        let previous = state.auto_scaling.clone();
        let mut next = previous.clone().unwrap_or_default();

        if let Some(write_upd) = &request.provisioned_write_capacity_auto_scaling_update {
            next.write_capacity = Some(crate::global_tables::apply_autoscaling_update(
                next.write_capacity.as_ref(),
                write_upd,
            )?);
        }
        for gsi_upd in &request.global_secondary_index_updates {
            if !state
                .description
                .global_secondary_indexes
                .iter()
                .any(|g| g.index_name == gsi_upd.index_name)
            {
                return Err(ApiError::validation("global secondary index not found"));
            }
            if let Some(write_upd) = &gsi_upd.provisioned_write_capacity_auto_scaling_update {
                let updated = crate::global_tables::apply_autoscaling_update(
                    next.gsi_write_capacity.get(&gsi_upd.index_name),
                    write_upd,
                )?;
                next.gsi_write_capacity
                    .insert(gsi_upd.index_name.clone(), updated);
            }
        }
        for replica_upd in &request.replica_updates {
            if !valid_regions.iter().any(|r| r == &replica_upd.region_name) {
                return Err(ApiError::new(
                    400,
                    "ReplicaNotFoundException",
                    "replica not found",
                ));
            }
            if let Some(read_upd) =
                &replica_upd.replica_provisioned_read_capacity_auto_scaling_update
            {
                let updated = crate::global_tables::apply_autoscaling_update(
                    next.replica_read_capacity.get(&replica_upd.region_name),
                    read_upd,
                )?;
                next.replica_read_capacity
                    .insert(replica_upd.region_name.clone(), updated);
            }
            for gsi_upd in &replica_upd.replica_global_secondary_index_updates {
                if !state
                    .description
                    .global_secondary_indexes
                    .iter()
                    .any(|g| g.index_name == gsi_upd.index_name)
                {
                    return Err(ApiError::validation("global secondary index not found"));
                }
                if let Some(read_upd) = &gsi_upd.provisioned_read_capacity_auto_scaling_update {
                    let per_region = next
                        .replica_gsi_read_capacity
                        .entry(replica_upd.region_name.clone())
                        .or_default();
                    let updated = crate::global_tables::apply_autoscaling_update(
                        per_region.get(&gsi_upd.index_name),
                        read_upd,
                    )?;
                    per_region.insert(gsi_upd.index_name.clone(), updated);
                }
            }
        }

        let state = self.tables.get_mut(&request.table_name).unwrap();
        state.auto_scaling = Some(next);
        let desc = crate::global_tables::build_table_autoscaling_description(
            &state.description,
            &home_region,
            state.auto_scaling.as_ref(),
        );
        self.dirty_tables.insert(request.table_name.clone());
        if let Err(err) = self.persist() {
            self.tables
                .get_mut(&request.table_name)
                .unwrap()
                .auto_scaling = previous;
            return Err(err);
        }
        Ok(encode(
            &crate::global_tables::TableAutoScalingDescriptionResponse {
                table_auto_scaling_description: desc,
            },
        ))
    }

    // --- DAX control-plane metadata ---------------------------------------

    fn mutate_dax<T>(
        &mut self,
        op: impl FnOnce(&mut crate::dax::DaxState) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let previous = self.dax.clone();
        let res = op(&mut self.dax)?;
        if let Err(err) = self.persist() {
            self.dax = previous;
            return Err(err);
        }
        Ok(res)
    }

    pub fn dax_create_cluster(&mut self, req: &crate::dax::CreateClusterRequest) -> OpResult {
        let region = self.config.region().to_string();
        let now = self.now_unix();
        let cluster = self.mutate_dax(|d| crate::dax::create_cluster(d, &region, now, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_describe_clusters(&self, req: &crate::dax::DescribeClustersRequest) -> OpResult {
        let (clusters, next_token) = crate::dax::describe_clusters(&self.dax, req)?;
        let mut entries = vec![("Clusters", serde_json::to_value(clusters).unwrap())];
        if let Some(tok) = next_token {
            entries.push(("NextToken", Value::String(tok)));
        }
        crate::dax::json_obj_response(entries)
    }

    pub fn dax_update_cluster(&mut self, req: &crate::dax::UpdateClusterRequest) -> OpResult {
        let cluster = self.mutate_dax(|d| crate::dax::update_cluster(d, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_delete_cluster(&mut self, req: &crate::dax::DeleteClusterRequest) -> OpResult {
        let cluster = self.mutate_dax(|d| crate::dax::delete_cluster(d, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_increase_replication_factor(
        &mut self,
        req: &crate::dax::IncreaseReplicationFactorRequest,
    ) -> OpResult {
        let region = self.config.region().to_string();
        let now = self.now_unix();
        let cluster =
            self.mutate_dax(|d| crate::dax::increase_replication_factor(d, &region, now, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_decrease_replication_factor(
        &mut self,
        req: &crate::dax::DecreaseReplicationFactorRequest,
    ) -> OpResult {
        let cluster = self.mutate_dax(|d| crate::dax::decrease_replication_factor(d, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_reboot_node(&mut self, req: &crate::dax::RebootNodeRequest) -> OpResult {
        let cluster = self.mutate_dax(|d| crate::dax::reboot_node(d, req))?;
        crate::dax::json_obj_response(vec![("Cluster", serde_json::to_value(cluster).unwrap())])
    }

    pub fn dax_create_subnet_group(
        &mut self,
        req: &crate::dax::CreateSubnetGroupRequest,
    ) -> OpResult {
        let region = self.config.region().to_string();
        let group = self.mutate_dax(|d| crate::dax::create_subnet_group(d, &region, req))?;
        crate::dax::json_obj_response(vec![("SubnetGroup", serde_json::to_value(group).unwrap())])
    }

    pub fn dax_describe_subnet_groups(
        &self,
        req: &crate::dax::DescribeSubnetGroupsRequest,
    ) -> OpResult {
        let (groups, next_token) = crate::dax::describe_subnet_groups(&self.dax, req)?;
        let mut entries = vec![("SubnetGroups", serde_json::to_value(groups).unwrap())];
        if let Some(tok) = next_token {
            entries.push(("NextToken", Value::String(tok)));
        }
        crate::dax::json_obj_response(entries)
    }

    pub fn dax_update_subnet_group(
        &mut self,
        req: &crate::dax::UpdateSubnetGroupRequest,
    ) -> OpResult {
        let region = self.config.region().to_string();
        let group = self.mutate_dax(|d| crate::dax::update_subnet_group(d, &region, req))?;
        crate::dax::json_obj_response(vec![("SubnetGroup", serde_json::to_value(group).unwrap())])
    }

    pub fn dax_delete_subnet_group(
        &mut self,
        req: &crate::dax::DeleteSubnetGroupRequest,
    ) -> OpResult {
        let msg = self.mutate_dax(|d| crate::dax::delete_subnet_group(d, req))?;
        crate::dax::json_obj_response(vec![("DeletionMessage", Value::String(msg))])
    }

    pub fn dax_create_parameter_group(
        &mut self,
        req: &crate::dax::CreateParameterGroupRequest,
    ) -> OpResult {
        let group = self.mutate_dax(|d| crate::dax::create_parameter_group(d, req))?;
        crate::dax::json_obj_response(vec![(
            "ParameterGroup",
            serde_json::to_value(group).unwrap(),
        )])
    }

    pub fn dax_describe_parameter_groups(
        &self,
        req: &crate::dax::DescribeParameterGroupsRequest,
    ) -> OpResult {
        let (groups, next_token) = crate::dax::describe_parameter_groups(&self.dax, req)?;
        let mut entries = vec![("ParameterGroups", serde_json::to_value(groups).unwrap())];
        if let Some(tok) = next_token {
            entries.push(("NextToken", Value::String(tok)));
        }
        crate::dax::json_obj_response(entries)
    }

    pub fn dax_update_parameter_group(
        &mut self,
        req: &crate::dax::UpdateParameterGroupRequest,
    ) -> OpResult {
        let group = self.mutate_dax(|d| crate::dax::update_parameter_group(d, req))?;
        crate::dax::json_obj_response(vec![(
            "ParameterGroup",
            serde_json::to_value(group).unwrap(),
        )])
    }

    pub fn dax_delete_parameter_group(
        &mut self,
        req: &crate::dax::DeleteParameterGroupRequest,
    ) -> OpResult {
        let msg = self.mutate_dax(|d| crate::dax::delete_parameter_group(d, req))?;
        crate::dax::json_obj_response(vec![("DeletionMessage", Value::String(msg))])
    }

    pub fn dax_describe_parameters(&self, req: &crate::dax::DescribeParametersRequest) -> OpResult {
        let params = crate::dax::describe_parameters(&self.dax, req)?;
        crate::dax::json_obj_response(vec![("Parameters", serde_json::to_value(params).unwrap())])
    }

    pub fn dax_list_tags(&self, req: &crate::dax::DaxListTagsRequest) -> OpResult {
        let tags = crate::dax::list_tags(&self.dax, req)?;
        crate::dax::json_obj_response(vec![("Tags", serde_json::to_value(tags).unwrap())])
    }

    pub fn dax_tag_resource(&mut self, req: &crate::dax::DaxTagResourceRequest) -> OpResult {
        let tags = self.mutate_dax(|d| crate::dax::tag_resource(d, req))?;
        crate::dax::json_obj_response(vec![("Tags", serde_json::to_value(tags).unwrap())])
    }

    pub fn dax_untag_resource(&mut self, req: &crate::dax::DaxUntagResourceRequest) -> OpResult {
        let tags = self.mutate_dax(|d| crate::dax::untag_resource(d, req))?;
        crate::dax::json_obj_response(vec![("Tags", serde_json::to_value(tags).unwrap())])
    }

    fn enable_stream_description(
        &self,
        description: &mut TableDescription,
        spec: &StreamSpecification,
    ) {
        let mut label = description.latest_stream_label.clone();
        if label.is_empty() {
            label = time_util::stream_label(self.now_millis());
        }
        description.latest_stream_label = label.clone();
        // legacy: `description.TableArn + "/stream/" + label`, with a fallback for an
        // empty TableArn. Our TableArn is always populated, but reproduce the
        // fallback path for exactness.
        let mut arn = format!("{}/stream/{label}", description.table_arn);
        if arn == format!("/stream/{label}") {
            arn = format!(
                "arn:aws:dynamodb:{}:{ACCOUNT_ID}:table/{}/stream/{label}",
                self.config.region(),
                description.table_name
            );
        }
        description.latest_stream_arn = arn;
        description.stream_specification = Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: spec.stream_view_type.clone(),
        });
    }
}

/// Mirrors [`crate::persistence::PersistedTable`]'s shape, field order, and
/// `omitempty` rules exactly, but borrows `items` / `stream_records` instead
/// of cloning them — encoding a dirty table costs one pass over data it
/// already owns, not a clone followed by a pass.
#[derive(serde::Serialize)]
struct PersistedTableRef<'a> {
    description: &'a TableDescription,
    items: &'a BTreeMap<String, Item>,
    #[serde(rename = "streamRecords", skip_serializing_if = "ref_vec_is_empty")]
    stream_records: &'a Vec<crate::model::StreamRecord>,
    #[serde(skip_serializing_if = "ref_map_is_empty")]
    tags: &'a BTreeMap<String, String>,
    #[serde(
        rename = "continuousBackups",
        skip_serializing_if = "ref_option_is_none"
    )]
    continuous_backups: &'a Option<ContinuousBackupsDescription>,
    #[serde(rename = "resourcePolicy", skip_serializing_if = "ref_string_is_empty")]
    resource_policy: &'a String,
    #[serde(
        rename = "resourcePolicyRevision",
        skip_serializing_if = "ref_string_is_empty"
    )]
    resource_policy_revision: &'a String,
    #[serde(rename = "autoScaling", skip_serializing_if = "ref_option_is_none")]
    auto_scaling: &'a Option<crate::global_tables::TableAutoScalingState>,
}

fn ref_vec_is_empty<T>(value: &&Vec<T>) -> bool {
    value.is_empty()
}

fn ref_map_is_empty<K: Ord, V>(value: &&BTreeMap<K, V>) -> bool {
    value.is_empty()
}

fn ref_option_is_none<T>(value: &&Option<T>) -> bool {
    value.is_none()
}

fn ref_string_is_empty(value: &&String) -> bool {
    value.is_empty()
}

/// Encodes one table's persisted JSON object: HTML-escaped, no trailing
/// newline — the unit of work cached in `Server::table_cache`.
fn encode_persisted_table(state: &TableState) -> Vec<u8> {
    wire_json::marshal(&PersistedTableRef {
        description: &state.description,
        items: &state.items,
        stream_records: &state.stream_records,
        tags: &state.tags,
        continuous_backups: &state.continuous_backups,
        resource_policy: &state.resource_policy,
        resource_policy_revision: &state.resource_policy_revision,
        auto_scaling: &state.auto_scaling,
    })
}

fn effective_select(select: &str, projection_expression: &str) -> String {
    if !select.trim().is_empty() {
        return select.trim().to_ascii_uppercase();
    }
    if !projection_expression.trim().is_empty() {
        "SPECIFIC_ATTRIBUTES".to_string()
    } else {
        "ALL_ATTRIBUTES".to_string()
    }
}

fn upsert_replica_gsi_settings<'a>(
    settings: &'a mut crate::global_tables::ReplicaSettingsDescription,
    index_name: &str,
) -> &'a mut crate::global_tables::ReplicaGlobalSecondaryIndexSettingsDescription {
    if let Some(pos) = settings
        .replica_global_secondary_index_settings
        .iter()
        .position(|g| g.index_name == index_name)
    {
        return &mut settings.replica_global_secondary_index_settings[pos];
    }
    settings.replica_global_secondary_index_settings.push(
        crate::global_tables::ReplicaGlobalSecondaryIndexSettingsDescription {
            index_name: index_name.to_string(),
            index_status: "ACTIVE".to_string(),
            ..Default::default()
        },
    );
    settings
        .replica_global_secondary_index_settings
        .last_mut()
        .unwrap()
}

fn billing_mode(value: &str) -> String {
    if value.is_empty() {
        "PAY_PER_REQUEST".to_string()
    } else {
        value.to_string()
    }
}

/// `strings.ToUpper(defaultString(value, "NONE"))` — empty becomes "NONE".
fn upper_or_none(value: &str) -> String {
    if value.is_empty() {
        "NONE".to_string()
    } else {
        value.to_uppercase()
    }
}

/// Mirrors `validReturnConsumedCapacity` (empty allowed; case-insensitive).
fn valid_return_consumed_capacity(value: &str) -> bool {
    matches!(upper_or_none(value).as_str(), "NONE" | "TOTAL" | "INDEXES")
}

/// Attributes that are new or changed from old to new, mirroring
/// `updatedAttributes` (used by `ReturnValues=UPDATED_NEW`).
fn updated_attributes(old: &Item, new: &Item) -> Item {
    let mut result = Item::new();
    for (name, new_attr) in new {
        match old.get(name) {
            Some(old_attr) if attribute_values_equal(old_attr, new_attr) => {}
            _ => {
                result.insert(name.clone(), new_attr.clone());
            }
        }
    }
    result
}

/// Old values of attributes that were changed or removed, mirroring
/// `updatedOldAttributes` (used by `ReturnValues=UPDATED_OLD`).
fn updated_old_attributes(old: &Item, new: &Item) -> Item {
    let mut result = Item::new();
    for (name, old_attr) in old {
        match new.get(name) {
            Some(new_attr) if attribute_values_equal(old_attr, new_attr) => {}
            _ => {
                result.insert(name.clone(), old_attr.clone());
            }
        }
    }
    result
}

/// Adds the `ConsumedCapacity` field unless the mode is empty/NONE. Mirrors
/// `addConsumedCapacity`: `CapacityUnits` is the JSON integer `1` (legacy writes
/// `float64(1)`, which marshals as `1`).
fn add_consumed_capacity(response: &mut Map<String, Value>, table_name: &str, mode: &str) {
    if mode.is_empty() || mode.eq_ignore_ascii_case("NONE") {
        return;
    }
    let mut cap = Map::new();
    cap.insert(
        "TableName".to_string(),
        Value::String(table_name.to_string()),
    );
    cap.insert("CapacityUnits".to_string(), Value::from(1));
    response.insert("ConsumedCapacity".to_string(), Value::Object(cap));
}

/// Appends a per-table `ConsumedCapacity` entry unless mode is empty/NONE.
/// Mirrors `appendBatchConsumedCapacity`.
fn append_batch_consumed_capacity(values: &mut Vec<Value>, table_name: &str, mode: &str) {
    if mode.is_empty() || mode.eq_ignore_ascii_case("NONE") {
        return;
    }
    let mut cap = Map::new();
    cap.insert(
        "TableName".to_string(),
        Value::String(table_name.to_string()),
    );
    cap.insert("CapacityUnits".to_string(), Value::from(1));
    values.push(Value::Object(cap));
}

/// A planned write for batch/transact apply: a target table, internal key, and
/// either the item to put (`Some`) or a delete (`None`).
struct PlannedWrite {
    table: String,
    key: String,
    put: Option<Item>,
}

/// Counts the set operations on a transact-write item, mirroring
/// `countTransactWriteOperations`.
fn count_transact_write_operations(item: &TransactWriteItem) -> usize {
    item.put.is_some() as usize
        + item.update.is_some() as usize
        + item.delete.is_some() as usize
        + item.condition_check.is_some() as usize
}

/// The cancelled-transaction error legacy returns for any failed condition inside a
/// transact-write (`TransactionCanceledException` / "transaction cancelled").
fn transaction_cancelled() -> ApiError {
    ApiError::new(400, "TransactionCanceledException", "transaction cancelled")
}

/// The TTL description for a table (DISABLED when unset). Mirrors `ttlDescription`.
fn ttl_description(description: &TableDescription) -> TimeToLiveDescription {
    match &description.time_to_live_description {
        Some(d) => d.clone(),
        None => TimeToLiveDescription {
            attribute_name: String::new(),
            time_to_live_status: "DISABLED".to_string(),
        },
    }
}

/// True when an item's TTL attribute (a UNIX-seconds number) is at or before
/// `now_unix`. Mirrors `ttlItemExpired`.
/// The item's TTL value when it is a valid number (the only values TTL acts on).
fn ttl_number<'a>(value: &'a Item, attribute_name: &str) -> Option<&'a str> {
    value
        .get(attribute_name)
        .and_then(|a| a.as_object())
        .and_then(|o| o.get("N"))
        .and_then(Value::as_str)
        .filter(|s| crate::number::is_valid_number(s))
}

fn ttl_item_expired(value: &Item, attribute_name: &str, now_unix: i64) -> bool {
    let Some(seconds) = ttl_number(value, attribute_name) else {
        return false;
    };
    // Expired when the stored expiry is <= now.
    crate::number::compare_number_strings(seconds, &now_unix.to_string())
        != std::cmp::Ordering::Greater
}

/// The default/active continuous-backups description for a table. Mirrors
/// `continuousBackupsDescriptionForState`.
fn continuous_backups_for_state(
    value: Option<&ContinuousBackupsDescription>,
) -> ContinuousBackupsDescription {
    match value {
        Some(d) => d.clone(),
        None => ContinuousBackupsDescription {
            continuous_backups_status: "ENABLED".to_string(),
            point_in_time_recovery_description: PointInTimeRecoveryDescription {
                point_in_time_recovery_status: "DISABLED".to_string(),
            },
        },
    }
}

/// Builds a backup description for a table snapshot. Mirrors
/// `backupDescriptionForTable`.
fn backup_description_for_table(
    description: &TableDescription,
    backup_name: &str,
    created_at: i64,
) -> BackupDescription {
    let backup_arn = format!(
        "{}/backup/{created_at}-{backup_name}",
        description.table_arn
    );
    let billing_mode = description
        .billing_mode_summary
        .as_ref()
        .map(|b| b.billing_mode.clone())
        .unwrap_or_else(|| "PAY_PER_REQUEST".to_string());
    BackupDescription {
        backup_details: BackupDetails {
            backup_arn,
            backup_creation_date_time: created_at,
            backup_name: backup_name.to_string(),
            backup_size_bytes: description.table_size_bytes,
            backup_status: "AVAILABLE".to_string(),
            backup_type: "USER".to_string(),
        },
        source_table_details: SourceTableDetails {
            attribute_definitions: description.attribute_definitions.clone(),
            billing_mode,
            item_count: description.item_count,
            key_schema: description.key_schema.clone(),
            table_arn: description.table_arn.clone(),
            table_creation_date_time: description.creation_date_time,
            table_id: description.table_arn.clone(),
            table_name: description.table_name.clone(),
            table_size_bytes: description.table_size_bytes,
        },
    }
}

/// Builds a `ListBackups` summary, mirroring `backupSummaryForDescription`.
fn backup_summary_for_description(description: &BackupDescription) -> BackupSummary {
    BackupSummary {
        backup_arn: description.backup_details.backup_arn.clone(),
        backup_creation_date_time: description.backup_details.backup_creation_date_time,
        backup_name: description.backup_details.backup_name.clone(),
        backup_size_bytes: description.backup_details.backup_size_bytes,
        backup_status: description.backup_details.backup_status.clone(),
        backup_type: description.backup_details.backup_type.clone(),
        table_arn: description.source_table_details.table_arn.clone(),
        table_name: description.source_table_details.table_name.clone(),
    }
}

/// SHA-256 hex of the policy string, mirroring `resourcePolicyRevision`.
fn resource_policy_revision(policy: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(policy.as_bytes());
    hex::encode(hasher.finalize())
}

/// True when a table has an enabled stream.
fn stream_enabled(description: &TableDescription) -> bool {
    description
        .stream_specification
        .as_ref()
        .map(|s| s.stream_enabled)
        .unwrap_or(false)
}

/// Builds the `StreamDescription` for a table, mirroring
/// `streamDescriptionForTable` (one fixed shard `shardId-000000000000`).
fn stream_description_for_table(description: &TableDescription) -> StreamDescription {
    let stream_view_type = description
        .stream_specification
        .as_ref()
        .map(|s| s.stream_view_type.clone())
        .unwrap_or_default();
    StreamDescription {
        creation_request_date_time: description.creation_date_time,
        key_schema: description.key_schema.clone(),
        last_evaluated_shard_id: String::new(),
        shards: vec![ShardDescription {
            sequence_number_range: SequenceNumberRange {
                ending_sequence_number: String::new(),
                starting_sequence_number: "0".to_string(),
            },
            shard_id: "shardId-000000000000".to_string(),
        }],
        stream_arn: description.latest_stream_arn.clone(),
        stream_label: description.latest_stream_label.clone(),
        stream_status: "ENABLED".to_string(),
        stream_view_type,
        table_name: description.table_name.clone(),
    }
}

fn projection_from_request(req: &IndexProjectionRequest) -> IndexProjection {
    let mut projection_type = req.projection_type.clone();
    if projection_type.is_empty() {
        projection_type = "ALL".to_string();
    }
    IndexProjection {
        projection_type,
        non_key_attributes: req.non_key_attributes.clone(),
    }
}

fn gsi_descriptions(
    region: &str,
    table_name: &str,
    indexes: &[GlobalSecondaryIndexRequest],
) -> Vec<GlobalSecondaryIndexDescription> {
    indexes
        .iter()
        .map(|index| GlobalSecondaryIndexDescription {
            index_arn: format!(
                "arn:aws:dynamodb:{region}:{ACCOUNT_ID}:table/{table_name}/index/{}",
                index.index_name
            ),
            index_name: index.index_name.clone(),
            index_size_bytes: 0,
            index_status: "ACTIVE".to_string(),
            item_count: 0,
            key_schema: index.key_schema.clone(),
            projection: projection_from_request(&index.projection),
            provisioned_throughput: BTreeMap::new(),
        })
        .collect()
}

fn lsi_descriptions(
    region: &str,
    table_name: &str,
    indexes: &[LocalSecondaryIndexRequest],
) -> Vec<LocalSecondaryIndexDescription> {
    indexes
        .iter()
        .map(|index| LocalSecondaryIndexDescription {
            index_arn: format!(
                "arn:aws:dynamodb:{region}:{ACCOUNT_ID}:table/{table_name}/index/{}",
                index.index_name
            ),
            index_name: index.index_name.clone(),
            index_size_bytes: 0,
            item_count: 0,
            key_schema: index.key_schema.clone(),
            projection: projection_from_request(&index.projection),
        })
        .collect()
}

fn table_has_index(description: &TableDescription, index_name: &str) -> bool {
    description
        .global_secondary_indexes
        .iter()
        .any(|i| i.index_name == index_name)
        || description
            .local_secondary_indexes
            .iter()
            .any(|i| i.index_name == index_name)
}

fn attribute_definition_set(
    existing: &[AttributeDefinition],
    updates: &[AttributeDefinition],
) -> std::collections::BTreeSet<String> {
    let mut set = std::collections::BTreeSet::new();
    for definition in existing {
        set.insert(definition.attribute_name.clone());
    }
    for definition in updates {
        if !definition.attribute_name.is_empty() {
            set.insert(definition.attribute_name.clone());
        }
    }
    set
}

fn merge_attribute_definitions(
    existing: &[AttributeDefinition],
    updates: &[AttributeDefinition],
) -> Vec<AttributeDefinition> {
    let mut merged = existing.to_vec();
    let mut seen: std::collections::BTreeSet<String> =
        existing.iter().map(|d| d.attribute_name.clone()).collect();
    for definition in updates {
        if definition.attribute_name.is_empty() || seen.contains(&definition.attribute_name) {
            continue;
        }
        merged.push(definition.clone());
        seen.insert(definition.attribute_name.clone());
    }
    merged
}

fn validate_global_secondary_index_create(
    index: &GlobalSecondaryIndexRequest,
    attributes: &std::collections::BTreeSet<String>,
    description: &TableDescription,
) -> Result<(), String> {
    if index.index_name.is_empty() {
        return Err("global secondary index name is required".to_string());
    }
    if table_has_index(description, &index.index_name) {
        return Err("secondary index name already exists".to_string());
    }
    if index.key_schema.is_empty() {
        return Err("global secondary index key schema is required".to_string());
    }
    let mut hash_keys = 0;
    let mut range_keys = 0;
    for element in &index.key_schema {
        if !attributes.contains(element.attribute_name.as_str()) {
            return Err("global secondary index key schema attributes must be defined".to_string());
        }
        match element.key_type.as_str() {
            "HASH" => hash_keys += 1,
            "RANGE" => range_keys += 1,
            _ => return Err("global secondary index key type must be HASH or RANGE".to_string()),
        }
    }
    if hash_keys != 1 || range_keys > 1 || index.key_schema.len() > 2 {
        return Err(
            "global secondary index key schema must include one HASH key and at most one RANGE key"
                .to_string(),
        );
    }
    if !matches!(
        index.projection.projection_type.as_str(),
        "" | "ALL" | "KEYS_ONLY" | "INCLUDE"
    ) {
        return Err(
            "global secondary index projection type must be ALL, KEYS_ONLY, or INCLUDE".to_string(),
        );
    }
    Ok(())
}

fn apply_global_secondary_index_updates(
    description: &mut TableDescription,
    region: &str,
    definitions: &[AttributeDefinition],
    updates: &[GlobalSecondaryIndexUpdate],
) -> Result<(), String> {
    validate_attribute_definition_updates(&description.attribute_definitions, definitions)?;
    let attributes = attribute_definition_set(&description.attribute_definitions, definitions);
    for update in updates {
        let actions = update.create.is_some() as u8
            + update.delete.is_some() as u8
            + update.update.is_some() as u8;
        if actions != 1 {
            return Err(
                "each global secondary index update must contain exactly one action".to_string(),
            );
        }
        if update.update.is_some() {
            return Err("global secondary index throughput updates are not supported".to_string());
        }
        if let Some(create) = &update.create {
            validate_global_secondary_index_create(create, &attributes, description)?;
            let merged =
                merge_attribute_definitions(&description.attribute_definitions, definitions);
            description.attribute_definitions = merged;
            let mut created = gsi_descriptions(
                region,
                &description.table_name,
                std::slice::from_ref(create),
            );
            description.global_secondary_indexes.append(&mut created);
            continue;
        }
        if let Some(delete) = &update.delete {
            match description
                .global_secondary_indexes
                .iter()
                .position(|i| i.index_name == delete.index_name)
            {
                Some(i) => {
                    description.global_secondary_indexes.remove(i);
                }
                None => return Err("global secondary index does not exist".to_string()),
            }
        }
    }
    Ok(())
}

fn item_has_all_keys(value: &Item, schema: &[KeySchemaElement]) -> bool {
    schema
        .iter()
        .all(|element| value.contains_key(&element.attribute_name))
}

/// Incrementally updates per-index `ItemCount` for one item replacing
/// another, keeping it equal to what `update_index_item_counts` would
/// recompute without walking the whole table.
fn adjust_index_item_counts(state: &mut TableState, old: Option<&Item>, new: Option<&Item>) {
    // Every incremental item write passes through here; keep the TTL lower
    // bound valid for the item being written.
    if let (Some(hint), Some(item)) = (state.ttl_hint.as_mut(), new) {
        hint.lower_to(item);
    }
    let delta = |schema: &[KeySchemaElement]| {
        i64::from(new.is_some_and(|i| item_has_all_keys(i, schema)))
            - i64::from(old.is_some_and(|i| item_has_all_keys(i, schema)))
    };
    for index in &mut state.description.global_secondary_indexes {
        index.item_count += delta(&index.key_schema);
    }
    for index in &mut state.description.local_secondary_indexes {
        index.item_count += delta(&index.key_schema);
    }
}

/// Recomputes per-index `ItemCount` from the table's items. Mirrors
/// `updateIndexItemCounts`.
pub(crate) fn update_index_item_counts(state: &mut TableState) {
    // Called after bulk changes (load, rollbacks): the TTL bound may no
    // longer cover every item.
    state.ttl_hint = None;
    let items: Vec<&Item> = state.items.values().collect();
    for index in &mut state.description.global_secondary_indexes {
        index.item_count = items
            .iter()
            .filter(|item| item_has_all_keys(item, &index.key_schema))
            .count() as i64;
    }
    for index in &mut state.description.local_secondary_indexes {
        index.item_count = items
            .iter()
            .filter(|item| item_has_all_keys(item, &index.key_schema))
            .count() as i64;
    }
}
