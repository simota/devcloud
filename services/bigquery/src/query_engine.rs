//! Query execution over stored table data — port of
//! `internal/services/bigquery/query_engine.rs`, plus the helpers it leans on
//! from the job layer: `pageQueryResponse` (job_handlers.rs) and
//! `normalizeTableReference`/`validateTableReference` (job_load_extract.rs),
//! which the job handlers (part 3) reuse.

use crate::job_submission::{JobError, NewJob};
use crate::model::{
    ErrorProto, JobConfiguration, JobReference, QueryJobConfiguration, QueryJobRecord,
    QueryResponse, QueryStatistics, StoredRow, TableReference, TableResource, TableSchema,
};
use crate::responses::{dataset_etag, default_string, unix_millis_string};
use crate::server::{now_unix_nanos, Server};
use crate::sql_eval::{
    dry_run_parsed_query_with_server, execute_parsed_query_with_server,
    query_result_rows_to_stored_rows, QueryExecutionResult,
};
use crate::sql_parser::{
    bind_query_parameters, parse_simple_select, FromSource, SimpleSelectQuery,
};
use crate::validation::validate_resource_id;

const LEGACY_SQL_UNSUPPORTED: &str = "legacy SQL is not supported; set useLegacySql to false";

#[derive(Debug)]
pub(crate) enum QueryFailure {
    Invalid(String),
    Backend,
    Checkpoint,
}

impl From<String> for QueryFailure {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

impl From<&str> for QueryFailure {
    fn from(message: &str) -> Self {
        Self::Invalid(message.to_owned())
    }
}

impl QueryFailure {
    fn job_error(self) -> JobError {
        match self {
            Self::Invalid(message) => JobError::InvalidQuery(message),
            Self::Backend | Self::Checkpoint => JobError::Backend,
        }
    }

    fn status(self) -> ErrorProto {
        match self {
            Self::Invalid(message) => query_job_error(message),
            Self::Backend | Self::Checkpoint => ErrorProto {
                reason: "backendError".into(),
                message: "internal error".into(),
                ..Default::default()
            },
        }
    }
}

pub(crate) enum QuerySubmission {
    Insert,
    Immediate {
        max_results: Option<i64>,
        include_configuration: bool,
    },
}

impl Server {
    /// legacy `createQueryJob`.
    pub fn create_query_job(
        &self,
        request_project_id: &str,
        requested_ref: &JobReference,
        config: QueryJobConfiguration,
        max_results: Option<i64>,
        include_configuration: bool,
        dry_run: bool,
        use_legacy_sql: bool,
    ) -> Result<QueryJobRecord, String> {
        if use_legacy_sql {
            return Err(LEGACY_SQL_UNSUPPORTED.to_string());
        }
        let job = self
            .reserve_job(request_project_id, requested_ref, "devcloud_query")
            .map_err(|err| match err {
                JobError::Duplicate(id) => format!("already exists: job {id}"),
                other => other.to_string(),
            })?;
        self.run_query_job(
            job,
            config,
            dry_run,
            use_legacy_sql,
            QuerySubmission::Immediate {
                max_results,
                include_configuration,
            },
        )
        .map_err(|err| err.to_string())
    }

    pub(crate) fn run_query_job(
        &self,
        mut job: NewJob<'_>,
        config: QueryJobConfiguration,
        dry_run: bool,
        use_legacy_sql: bool,
        submission: QuerySubmission,
    ) -> Result<QueryJobRecord, JobError> {
        if use_legacy_sql {
            return Err(JobError::InvalidQuery(LEGACY_SQL_UNSUPPORTED.to_string()));
        }
        let configuration = JobConfiguration {
            query: config,
            dry_run,
            ..Default::default()
        };
        let include_configuration = !matches!(
            submission,
            QuerySubmission::Immediate {
                include_configuration: false,
                ..
            }
        );
        let config = if include_configuration {
            job.record.job.configuration = configuration;
            &job.record.job.configuration
        } else {
            &configuration
        };
        let mut checkpointed = false;
        let output = self.execute_job_query(&job.record.job.job_reference, config, &mut || {
            if !checkpointed {
                job.checkpoint().map_err(|_| QueryFailure::Checkpoint)?;
                checkpointed = true;
            }
            Ok(())
        });
        let (result, statistics) = match output {
            Ok(result) => result,
            Err(QueryFailure::Checkpoint) => return Err(JobError::Backend),
            Err(error) => {
                if !dry_run && matches!(submission, QuerySubmission::Insert) {
                    return job.finish(Some(error.status()));
                }
                return Err(error.job_error());
            }
        };
        job.record.response.total_rows = statistics.total_rows.clone();
        job.record.response.rows = result.rows;
        job.record.response.schema = TableSchema {
            fields: result.fields,
        };
        job.record.job.statistics.query = statistics;
        if include_configuration {
            job.record.job.configuration.query.use_legacy_sql = Some(false);
        }
        let mut completed = job.finish(None)?;
        if let QuerySubmission::Immediate { max_results, .. } = submission {
            completed.response = self.page_query_response(completed.response, 0, max_results);
        }
        Ok(completed)
    }

    fn execute_job_query(
        &self,
        job_ref: &JobReference,
        configuration: &JobConfiguration,
        before_write: &mut dyn FnMut() -> Result<(), QueryFailure>,
    ) -> Result<(QueryExecutionResult, QueryStatistics), QueryFailure> {
        let request_project_id = &job_ref.project_id;
        let config = &configuration.query;
        let dry_run = configuration.dry_run;
        let effective_query = bind_query_parameters(&config.query, &config.query_parameters)?;
        let result = self.execute_query_with_depth(
            request_project_id,
            &effective_query,
            dry_run,
            0,
            before_write,
        )?;
        if !config.destination_table.table_id.is_empty() && !dry_run {
            self.write_query_destination_table(request_project_id, config, &result, before_write)?;
        }
        let parsed_source = parse_simple_select(&effective_query, request_project_id)
            .ok()
            .map(|q| q.from_source);
        let bi_engine_statistics = self.compute_bi_engine_statistics(
            request_project_id,
            &job_ref.location,
            parsed_source.as_ref(),
        );
        let statistics = QueryStatistics {
            total_rows: result.rows.len().to_string(),
            cache_hit: false,
            dry_run,
            bi_engine_statistics,
        };
        Ok((result, statistics))
    }

    /// legacy `writeQueryDestinationTable`.
    fn write_query_destination_table(
        &self,
        request_project_id: &str,
        config: &QueryJobConfiguration,
        result: &QueryExecutionResult,
        before_write: &mut dyn FnMut() -> Result<(), QueryFailure>,
    ) -> Result<(), QueryFailure> {
        let destination_ref =
            normalize_table_reference(config.destination_table.clone(), request_project_id);
        validate_table_reference(&destination_ref)?;
        let dataset = self
            .read_dataset(&destination_ref.project_id, &destination_ref.dataset_id)
            .map_err(|_| QueryFailure::Backend)?;
        if dataset.is_none() {
            return Err(format!(
                "not found: dataset {}:{}",
                destination_ref.project_id, destination_ref.dataset_id
            )
            .into());
        }
        let create_disposition =
            default_string(config.create_disposition.clone(), "CREATE_IF_NEEDED");
        let write_disposition = default_string(config.write_disposition.clone(), "WRITE_EMPTY");
        if create_disposition != "CREATE_IF_NEEDED" && create_disposition != "CREATE_NEVER" {
            return Err(format!(
                "unsupported createDisposition {:?}",
                config.create_disposition
            )
            .into());
        }
        if write_disposition != "WRITE_EMPTY"
            && write_disposition != "WRITE_TRUNCATE"
            && write_disposition != "WRITE_APPEND"
        {
            return Err(format!(
                "unsupported writeDisposition {:?}",
                config.write_disposition
            )
            .into());
        }

        let table_lock = self.table_lock(
            &destination_ref.project_id,
            &destination_ref.dataset_id,
            &destination_ref.table_id,
        );
        let _guard = table_lock.lock().unwrap();
        let destination = self
            .read_table(
                &destination_ref.project_id,
                &destination_ref.dataset_id,
                &destination_ref.table_id,
            )
            .map_err(|_| QueryFailure::Backend)?;
        if destination.is_none() && create_disposition == "CREATE_NEVER" {
            return Err(format!(
                "not found: table {}:{}.{}",
                destination_ref.project_id, destination_ref.dataset_id, destination_ref.table_id
            )
            .into());
        }
        if destination.is_some() && write_disposition == "WRITE_EMPTY" {
            let existing_rows = self
                .read_rows(
                    &destination_ref.project_id,
                    &destination_ref.dataset_id,
                    &destination_ref.table_id,
                )
                .map_err(|_| QueryFailure::Backend)?;
            if !existing_rows.is_empty() {
                return Err("destination table is not empty".into());
            }
        }
        let result_schema = TableSchema {
            fields: result.fields.clone(),
        };
        if let Some(destination) = &destination {
            if write_disposition == "WRITE_APPEND" && destination.schema != result_schema {
                return Err("destination table schema does not match query result".into());
            }
        }

        let now = now_unix_nanos();
        let mut destination = match destination {
            Some(destination) if write_disposition != "WRITE_TRUNCATE" => destination,
            _ => TableResource {
                kind: "bigquery#table".to_string(),
                id: format!(
                    "{}:{}.{}",
                    destination_ref.project_id,
                    destination_ref.dataset_id,
                    destination_ref.table_id
                ),
                self_link: self.table_self_link(
                    &destination_ref.project_id,
                    &destination_ref.dataset_id,
                    &destination_ref.table_id,
                ),
                table_reference: destination_ref.clone(),
                table_type: "TABLE".to_string(),
                schema: result_schema.clone(),
                etag: dataset_etag(now),
                creation_time: unix_millis_string(now),
                last_modified_time: unix_millis_string(now),
                num_rows: "0".to_string(),
                num_bytes: "0".to_string(),
                location: self.default_location().to_string(),
                ..Default::default()
            },
        };
        destination.table_type = default_string(destination.table_type, "TABLE");
        destination.schema = result_schema;
        destination.etag = dataset_etag(now);
        destination.last_modified_time = unix_millis_string(now);
        before_write()?;
        self.write_table(&destination)
            .map_err(|_| QueryFailure::Backend)?;
        if write_disposition == "WRITE_TRUNCATE" {
            let rows_path = self.rows_path(
                &destination_ref.project_id,
                &destination_ref.dataset_id,
                &destination_ref.table_id,
            );
            if let Err(err) = std::fs::remove_file(&rows_path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    return Err(QueryFailure::Backend);
                }
            }
        }
        let rows = query_result_rows_to_stored_rows(result);
        if !rows.is_empty() {
            self.append_rows(
                &destination_ref.project_id,
                &destination_ref.dataset_id,
                &destination_ref.table_id,
                &rows,
            )
            .map_err(|_| QueryFailure::Backend)?;
        }
        // Query results carry no insert time.
        self.mark_rows_history_reset(
            &destination_ref.project_id,
            &destination_ref.dataset_id,
            &destination_ref.table_id,
        )
        .map_err(|_| QueryFailure::Backend)?;
        self.refresh_table_row_stats(&destination)
            .map_err(|_| QueryFailure::Backend)
    }

    /// legacy `dryRunQuery`.
    pub fn dry_run_query(
        &self,
        request_project_id: &str,
        raw_query: &str,
    ) -> Result<QueryExecutionResult, String> {
        self.execute_query_with_depth(request_project_id, raw_query, true, 0, &mut || Ok(()))
            .map_err(|err| err.job_error().to_string())
    }

    /// legacy `executeQuery`.
    pub fn execute_query(
        &self,
        request_project_id: &str,
        raw_query: &str,
    ) -> Result<QueryExecutionResult, String> {
        self.execute_query_with_depth(request_project_id, raw_query, false, 0, &mut || Ok(()))
            .map_err(|err| err.job_error().to_string())
    }

    /// legacy `executeQueryWithDepth`.
    fn execute_query_with_depth(
        &self,
        request_project_id: &str,
        raw_query: &str,
        dry_run: bool,
        depth: i32,
        before_write: &mut dyn FnMut() -> Result<(), QueryFailure>,
    ) -> Result<QueryExecutionResult, QueryFailure> {
        let trimmed = raw_query.strip_suffix(';').unwrap_or(raw_query).trim();
        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("CALL ") {
            return Ok(self.execute_call_procedure(trimmed, request_project_id, dry_run, depth)?);
        }
        if Self::is_create_model_query(trimmed) {
            return self.execute_create_model(
                trimmed,
                request_project_id,
                dry_run,
                depth,
                before_write,
            );
        }
        if Self::is_drop_model_query(trimmed) {
            return self.execute_drop_model(trimmed, request_project_id, dry_run, before_write);
        }
        Ok(self.execute_query_for_view(request_project_id, raw_query, dry_run, depth)?)
    }

    pub(crate) fn execute_query_for_view(
        &self,
        request_project_id: &str,
        raw_query: &str,
        dry_run: bool,
        depth: i32,
    ) -> Result<QueryExecutionResult, String> {
        let query = parse_simple_select(raw_query, request_project_id)?;
        let (schema, rows) = self.query_source(&query, request_project_id, dry_run, depth)?;
        if dry_run {
            let fields =
                dry_run_parsed_query_with_server(self, request_project_id, &schema, &query, depth)?;
            return Ok(QueryExecutionResult {
                fields,
                rows: Vec::new(),
            });
        }
        execute_parsed_query_with_server(self, request_project_id, &schema, &rows, &query, depth)
    }

    /// legacy `querySource`: the table's schema + rows, resolving VIEWs, SQL
    /// TVFs, and BigQuery ML table functions (bounded recursion depth of 8).
    fn query_source(
        &self,
        query: &SimpleSelectQuery,
        request_project_id: &str,
        dry_run: bool,
        depth: i32,
    ) -> Result<(TableSchema, Vec<StoredRow>), String> {
        match &query.from_source {
            FromSource::None => Ok((TableSchema::default(), Vec::new())),
            FromSource::TableValuedFunction { name_parts, args } => {
                let result =
                    self.execute_tvf(name_parts, args, request_project_id, dry_run, depth)?;
                let schema = TableSchema {
                    fields: result.fields.clone(),
                };
                if dry_run {
                    return Ok((schema, Vec::new()));
                }
                Ok((schema, query_result_rows_to_stored_rows(&result)))
            }
            FromSource::MlTableFunction {
                kind,
                model_project_id,
                model_dataset_id,
                model_id,
                input_sql,
            } => {
                let result = self.execute_ml_table_function(
                    *kind,
                    model_project_id,
                    model_dataset_id,
                    model_id,
                    input_sql.as_deref(),
                    request_project_id,
                    dry_run,
                    depth,
                )?;
                let schema = TableSchema {
                    fields: result.fields.clone(),
                };
                if dry_run {
                    return Ok((schema, Vec::new()));
                }
                Ok((schema, query_result_rows_to_stored_rows(&result)))
            }
            FromSource::Table {
                project_id,
                dataset_id,
                table_id,
            } => {
                let table = self
                    .read_table(project_id, dataset_id, table_id)
                    .map_err(|err| err.to_string())?;
                let Some(table) = table else {
                    return Err(format!(
                        "not found: table {project_id}:{dataset_id}.{table_id}"
                    ));
                };

                if table.table_type.eq_ignore_ascii_case("VIEW") {
                    let view = match &table.view {
                        Some(view) if !view.query.trim().is_empty() => view,
                        _ => {
                            return Err(format!(
                                "view {project_id}:{dataset_id}.{table_id} has no query"
                            ));
                        }
                    };
                    if view.use_legacy_sql {
                        return Err("legacy SQL views are not supported".to_string());
                    }
                    if depth >= 8 {
                        return Err("view reference depth exceeded".to_string());
                    }
                    let result =
                        self.execute_query_for_view(project_id, &view.query, dry_run, depth + 1)?;
                    let schema = TableSchema {
                        fields: result.fields.clone(),
                    };
                    if dry_run {
                        return Ok((schema, Vec::new()));
                    }
                    return Ok((schema, query_result_rows_to_stored_rows(&result)));
                }

                if dry_run {
                    return Ok((table.schema, Vec::new()));
                }
                let rows = self
                    .read_rows(project_id, dataset_id, table_id)
                    .map_err(|err| err.to_string())?;
                Ok((table.schema, rows))
            }
        }
    }

    /// legacy `pageQueryResponse` (job_handlers.rs): slices `rows` to the window
    /// and sets `pageToken` to the next offset when truncated.
    pub fn page_query_response(
        &self,
        response: QueryResponse,
        offset: i64,
        max_results: Option<i64>,
    ) -> QueryResponse {
        let total = response.rows.len() as i64;
        let offset = offset.max(0).min(total);
        // An absent maxResults keeps the default page size; an explicit 0
        // returns no rows (the client then fetches them via tabledata.list).
        let max_results = match max_results {
            Some(value) if (0..=self.max_result_rows()).contains(&value) => value,
            _ => self.max_result_rows(),
        };
        let end = (offset + max_results).min(total);
        let mut paged = response;
        paged.rows = paged.rows[offset as usize..end as usize].to_vec();
        paged.page_token = if end < total {
            end.to_string()
        } else {
            String::new()
        };
        paged
    }
}

fn query_job_error(message: String) -> ErrorProto {
    if message.starts_with("not found") {
        ErrorProto {
            reason: "notFound".to_string(),
            message,
            ..Default::default()
        }
    } else {
        ErrorProto {
            reason: "invalidQuery".to_string(),
            location: "query".to_string(),
            message,
        }
    }
}

/// legacy `normalizeTableReference` (job_load_extract.rs).
pub(crate) fn normalize_table_reference(
    mut table_ref: TableReference,
    default_project_id: &str,
) -> TableReference {
    if table_ref.project_id.is_empty() {
        table_ref.project_id = if default_project_id.is_empty() {
            "devcloud".to_string()
        } else {
            default_project_id.to_string()
        };
    }
    table_ref
}

/// legacy `validateTableReference` (job_load_extract.rs).
pub(crate) fn validate_table_reference(table_ref: &TableReference) -> Result<(), String> {
    validate_resource_id(&table_ref.project_id, "project")?;
    validate_resource_id(&table_ref.dataset_id, "dataset")?;
    validate_resource_id(&table_ref.table_id, "table")
}
