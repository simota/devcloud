//! Job handlers — port of `internal/services/bigquery/job_handlers.rs` plus
//! the inline job GET from legacy `handleJobs` (routes.rs, 3-part path).
//!
//! `insertJob` dispatches on the populated configuration exactly like legacy;
//! the copy/load/extract arms execute through `job_load_extract`.

use crate::model::{
    ErrorProto, JobCancelResponse, JobConfiguration, JobInsertRequest, JobResource,
    JobsListResponse,
};
use crate::responses::ApiResponse;
use crate::server::{now_unix_nanos, Server};
use crate::timestamp::{encode_query_response_timestamps, int64_timestamp_requested};
use crate::validation::{
    decode_body, explicit_max_results_from_request, max_results_from_request,
    row_offset_from_request, validate_resource_id, Query,
};

impl Server {
    /// `POST /bigquery/v2/projects/{p}/jobs` (legacy `insertJob`).
    pub fn insert_job(&self, project_id: &str, body: &[u8]) -> ApiResponse {
        let request: JobInsertRequest = match decode_body(body, self.max_request_bytes()) {
            Ok(request) => request,
            Err(()) => return ApiResponse::error(400, "invalid", "invalid json request"),
        };
        if !request.job_reference.project_id.is_empty()
            && request.job_reference.project_id != project_id
        {
            return ApiResponse::error(
                400,
                "invalid",
                "jobReference.projectId must match request project",
            );
        }
        if let Err(response) = self.check_new_job_id(project_id, &request.job_reference.job_id) {
            return response;
        }
        let config = request.configuration;
        if !config.query.query.trim().is_empty() {
            let use_legacy_sql = self.effective_use_legacy_sql(config.query.use_legacy_sql);
            let started = now_unix_nanos();
            let result = match self.create_query_job(
                project_id,
                &request.job_reference,
                config.query.clone(),
                None,
                true,
                config.dry_run,
                use_legacy_sql,
            ) {
                // A dry run or a legacy-SQL request is rejected outright, like
                // BigQuery; a query that fails to run is recorded as a failed job.
                Err(message) if config.dry_run || use_legacy_sql => Err(message),
                Err(message) => self.record_job(
                    project_id,
                    &request.job_reference,
                    JobConfiguration {
                        query: config.query,
                        ..Default::default()
                    },
                    started,
                    Some(query_job_error(message)),
                ),
                Ok(job) => Ok(job),
            };
            return match result {
                Err(message) => ApiResponse::error(400, "invalidQuery", &message),
                Ok(job) => {
                    self.emit_job_inserted(project_id, "query");
                    ApiResponse::json(200, &job.job)
                }
            };
        }
        if !config.copy.destination_table.table_id.is_empty() {
            return match self.create_copy_job(project_id, &request.job_reference, config.copy) {
                Err(message) => ApiResponse::error(400, "invalid", &message),
                Ok(job) => {
                    self.emit_job_inserted(project_id, "copy");
                    ApiResponse::json(200, &job.job)
                }
            };
        }
        if !config.load.destination_table.table_id.is_empty() {
            return match self.create_load_job(project_id, &request.job_reference, config.load) {
                Err(message) => ApiResponse::error(400, "invalid", &message),
                Ok(job) => {
                    self.emit_job_inserted(project_id, "load");
                    ApiResponse::json(200, &job.job)
                }
            };
        }
        if !config.extract.source_table.table_id.is_empty() {
            return match self.create_extract_job(project_id, &request.job_reference, config.extract)
            {
                Err(message) => ApiResponse::error(400, "invalid", &message),
                Ok(job) => {
                    self.emit_job_inserted(project_id, "extract");
                    ApiResponse::json(200, &job.job)
                }
            };
        }
        ApiResponse::error(
            400,
            "invalid",
            "configuration.query.query, configuration.copy, configuration.load, or configuration.extract is required",
        )
    }

    /// legacy `events.Emit(... "bigquery.job.inserted" ...)` in `insertJob`.
    fn emit_job_inserted(&self, project_id: &str, job_type: &str) {
        self.emit_event(
            "bigquery.job.inserted",
            serde_json::json!({"project": project_id, "jobType": job_type}),
        );
    }

    /// `GET /bigquery/v2/projects/{p}/jobs/{j}`. Validate the decoded job ID
    /// before it can be used as a storage path, just like cancel/delete/results.
    pub fn get_job(&self, project_id: &str, job_id: &str) -> ApiResponse {
        if let Err(message) = validate_resource_id(job_id, "job") {
            return ApiResponse::error(400, "invalid", &message);
        }
        match self.read_query_job(project_id, job_id) {
            Err(_) => ApiResponse::error(500, "backendError", "internal error"),
            Ok(None) => ApiResponse::error(
                404,
                "notFound",
                &format!("Not found: Job {project_id}:{job_id}"),
            ),
            Ok(Some(job)) => ApiResponse::json(200, &job.job),
        }
    }

    /// `GET /bigquery/v2/projects/{p}/jobs` (legacy `listJobs`).
    pub fn list_jobs(&self, project_id: &str, query: &Query) -> ApiResponse {
        let jobs = match self.read_query_job_records(project_id) {
            Ok(jobs) => jobs,
            Err(_) => return ApiResponse::error(500, "backendError", "internal error"),
        };
        let mut states = Vec::new();
        for value in query.get_all("stateFilter") {
            if !["done", "pending", "running"].contains(&value.to_ascii_lowercase().as_str()) {
                return ApiResponse::error(
                    400,
                    "invalid",
                    &format!("Invalid value for stateFilter: {value}"),
                );
            }
            states.push(value.to_ascii_uppercase());
        }
        let jobs: Vec<_> = if states.is_empty() {
            jobs
        } else {
            jobs.into_iter()
                .filter(|job| states.contains(&job.job.status.state))
                .collect()
        };
        let offset = match row_offset_from_request(query) {
            Ok(offset) => offset,
            Err(message) => return ApiResponse::error(400, "invalid", &message),
        };
        let max_results = match max_results_from_request(query) {
            Ok(max_results) => max_results,
            Err(message) => return ApiResponse::error(400, "invalid", &message),
        };
        let total = jobs.len() as i64;
        let offset = offset.min(total);
        let end = (offset + max_results).min(total);
        let items: Vec<JobResource> = jobs[offset as usize..end as usize]
            .iter()
            .map(|job| job.job.clone())
            .collect();
        let response = JobsListResponse {
            kind: "bigquery#jobList".to_string(),
            jobs: items,
            next_page_token: if end < total {
                end.to_string()
            } else {
                String::new()
            },
        };
        ApiResponse::json(200, &response)
    }

    /// `POST /bigquery/v2/projects/{p}/jobs/{j}/cancel` (legacy `cancelJob`).
    /// Every devcloud job is already DONE, so cancel just echoes it.
    pub fn cancel_job(&self, project_id: &str, job_id: &str) -> ApiResponse {
        if let Err(message) = validate_resource_id(job_id, "job") {
            return ApiResponse::error(400, "invalid", &message);
        }
        match self.read_query_job(project_id, job_id) {
            Err(_) => ApiResponse::error(500, "backendError", "internal error"),
            Ok(None) => ApiResponse::error(
                404,
                "notFound",
                &format!("Not found: Job {project_id}:{job_id}"),
            ),
            Ok(Some(job)) => ApiResponse::json(
                200,
                &JobCancelResponse {
                    kind: "bigquery#jobCancelResponse".to_string(),
                    job: job.job,
                },
            ),
        }
    }

    /// `DELETE /bigquery/v2/projects/{p}/jobs/{j}[/delete]`
    /// (legacy `deleteJobMetadata`).
    pub fn delete_job_metadata(&self, project_id: &str, job_id: &str) -> ApiResponse {
        if let Err(message) = validate_resource_id(job_id, "job") {
            return ApiResponse::error(400, "invalid", &message);
        }
        let path = self.query_job_path(project_id, job_id);
        match std::fs::remove_file(&path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => ApiResponse::error(
                404,
                "notFound",
                &format!("Not found: Job {project_id}:{job_id}"),
            ),
            Err(_) => ApiResponse::error(500, "backendError", "internal error"),
            Ok(()) => ApiResponse::no_content(),
        }
    }

    /// `GET /bigquery/v2/projects/{p}/queries/{j}` and
    /// `GET /bigquery/v2/projects/{p}/jobs/{j}/getQueryResults`
    /// (legacy `getQueryResults`, mounted on both paths).
    pub fn get_query_results(&self, project_id: &str, job_id: &str, query: &Query) -> ApiResponse {
        if let Err(message) = validate_resource_id(job_id, "job") {
            return ApiResponse::error(400, "invalid", &message);
        }
        let job = match self.read_query_job(project_id, job_id) {
            Err(_) => return ApiResponse::error(500, "backendError", "internal error"),
            Ok(None) => {
                return ApiResponse::error(
                    404,
                    "notFound",
                    &format!("Not found: Job {project_id}:{job_id}"),
                )
            }
            Ok(Some(job)) => job,
        };
        if let Some(error) = &job.job.status.error_result {
            let status = if error.reason == "notFound" { 404 } else { 400 };
            return ApiResponse::error(status, &error.reason, &error.message);
        }
        let offset = match row_offset_from_request(query) {
            Ok(offset) => offset,
            Err(message) => return ApiResponse::error(400, "invalid", &message),
        };
        let max_results = match explicit_max_results_from_request(query) {
            Ok(max_results) => max_results,
            Err(message) => return ApiResponse::error(400, "invalid", &message),
        };
        let mut response = self.page_query_response(job.response, offset, max_results);
        encode_query_response_timestamps(&mut response, int64_timestamp_requested(query));
        ApiResponse::json(200, &response)
    }
}

/// The `errorResult` of a query job that failed to run: a missing table is
/// `notFound`, anything else `invalidQuery`, like BigQuery.
fn query_job_error(message: String) -> ErrorProto {
    if message.starts_with("not found") {
        ErrorProto {
            reason: "notFound".to_string(),
            location: String::new(),
            message,
        }
    } else {
        ErrorProto {
            reason: "invalidQuery".to_string(),
            location: "query".to_string(),
            message,
        }
    }
}
