//! 1:1 port of `internal/services/bigquery/jobs_query_test.rs` (all 10 tests,
//! deferred from part 2 until the `/queries` handlers existed).
//!
//! The legacy tests drive `server.routes().ServeHTTP`; the routing layer arrives
//! in part 4, so these call `query_rows`/`get_query_results`/`get_job` with
//! the already-routed parameters — same scenarios, same expected statuses
//! and JSON.

use devcloud_bigquery::model::{JobReference, JobResource, QueryJobConfiguration, QueryResponse};
use devcloud_bigquery::server::{Config, Server};
use devcloud_bigquery::validation::Query;
use serde_json::json;

fn new_server(dir: &std::path::Path) -> Server {
    Server::new(Config {
        project: "local-project".to_string(),
        location: "US".to_string(),
        storage_path: dir.to_string_lossy().into_owned(),
        ..Default::default()
    })
}

fn create_dataset_for_test(server: &Server, project_id: &str, dataset_id: &str) {
    let body = format!("{{\"datasetReference\":{{\"datasetId\":\"{dataset_id}\"}}}}");
    let response = server.create_dataset(project_id, body.as_bytes());
    assert_eq!(
        response.status,
        200,
        "create dataset status = {}, body = {}",
        response.status,
        response.body_str()
    );
}

fn create_table_for_test(server: &Server, project_id: &str, dataset_id: &str, table_id: &str) {
    let body = format!(
        "{{\"tableReference\":{{\"tableId\":\"{table_id}\"}},\"schema\":{{\"fields\":[{{\"name\":\"id\",\"type\":\"STRING\",\"mode\":\"REQUIRED\"}},{{\"name\":\"name\",\"type\":\"STRING\"}},{{\"name\":\"age\",\"type\":\"INTEGER\"}},{{\"name\":\"active\",\"type\":\"BOOLEAN\"}}]}}}}"
    );
    let response = server.create_table(project_id, dataset_id, body.as_bytes());
    assert_eq!(
        response.status,
        200,
        "create table status = {}, body = {}",
        response.status,
        response.body_str()
    );
}

fn insert_rows_for_test(server: &Server, project_id: &str, dataset_id: &str, table_id: &str) {
    let body = r#"{"rows":[{"insertId":"row-1","json":{"id":"1","name":"Ada","age":37,"active":true}},{"insertId":"row-2","json":{"id":"2","name":"Grace","age":31,"active":true}}]}"#;
    let response = server.insert_rows(project_id, dataset_id, table_id, body.as_bytes());
    assert_eq!(
        response.status,
        200,
        "insert rows status = {}, body = {}",
        response.status,
        response.body_str()
    );
}

// legacy: TestJobsQueryPersistsResultsAndGetQueryResultsReturnsBigQueryShape
#[test]
fn jobs_query_persists_results_and_get_query_results_returns_bigquery_shape() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id, age FROM `local-project.analytics.people` WHERE age >= 30 ORDER BY id\",\"useLegacySql\":false,\"location\":\"US\"}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode query response");
    assert!(
        response.kind == "bigquery#queryResponse"
            && response.job_complete
            && response.total_rows == "2",
        "query response = {response:?}"
    );
    assert!(
        response.job_reference.project_id == "local-project"
            && !response.job_reference.job_id.is_empty()
            && response.job_reference.location == "US",
        "job reference = {:?}",
        response.job_reference
    );
    assert!(
        response.schema.fields.len() == 2
            && response.schema.fields[0].name == "id"
            && response.schema.fields[1].name == "age",
        "schema = {:?}",
        response.schema
    );
    assert!(
        response.rows.len() == 2 && response.rows[0].f[0].v == json!("1"),
        "rows = {:?}",
        response.rows
    );

    // GET /queries/{jobId}?maxResults=1 ...
    let results = server.get_query_results(
        "local-project",
        &response.job_reference.job_id,
        &Query::parse("maxResults=1"),
    );
    assert_eq!(
        results.status,
        200,
        "results status = {}, body = {}",
        results.status,
        results.body_str()
    );
    let results_response: QueryResponse =
        serde_json::from_slice(&results.body).expect("decode results response");
    assert!(
        results_response.job_complete
            && results_response.total_rows == "2"
            && results_response.page_token == "1"
            && results_response.rows.len() == 1,
        "results response = {results_response:?}"
    );

    // ... and the canonical GET /jobs/{jobId}/getQueryResults?maxResults=1
    // (same legacy handler mounted on both paths).
    let canonical_results = server.get_query_results(
        "local-project",
        &response.job_reference.job_id,
        &Query::parse("maxResults=1"),
    );
    assert_eq!(
        canonical_results.status,
        200,
        "canonical results status = {}, body = {}",
        canonical_results.status,
        canonical_results.body_str()
    );
    let canonical_response: QueryResponse =
        serde_json::from_slice(&canonical_results.body).expect("decode canonical results response");
    assert!(
        canonical_response.job_complete
            && canonical_response.total_rows == "2"
            && canonical_response.page_token == "1"
            && canonical_response.rows.len() == 1,
        "canonical results response = {canonical_response:?}"
    );

    let job = server.get_job("local-project", &response.job_reference.job_id);
    assert!(
        job.status == 200 && job.body_str().contains("\"state\":\"DONE\""),
        "job status/body = {} {}",
        job.status,
        job.body_str()
    );
}

// legacy: TestJobsQueryCanReadViewMetadataQuery
#[test]
fn jobs_query_can_read_view_metadata_query() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let view_body = "{
		\"tableReference\":{\"tableId\":\"active_people\"},
		\"type\":\"VIEW\",
		\"view\":{\"query\":\"SELECT id, name, age FROM `local-project.analytics.people` WHERE active = TRUE\",\"useLegacySql\":false}
	}";
    let create_view = server.create_table("local-project", "analytics", view_body.as_bytes());
    assert_eq!(
        create_view.status,
        200,
        "create view status = {}, body = {}",
        create_view.status,
        create_view.body_str()
    );

    let body = "{\"query\":\"SELECT id, name FROM `local-project.analytics.active_people` WHERE age >= 35 ORDER BY id\",\"useLegacySql\":false,\"location\":\"US\"}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "query view status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode view query response");
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "view query response = {response:?}"
    );
    assert!(
        response.schema.fields.len() == 2
            && response.schema.fields[0].name == "id"
            && response.schema.fields[1].name == "name",
        "view query schema = {:?}",
        response.schema
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("Ada"),
        "view query rows = {:?}",
        response.rows
    );

    let dry_run_body = "{\"query\":\"SELECT id, name FROM `local-project.analytics.active_people`\",\"useLegacySql\":false,\"dryRun\":true}";
    let dry_run = server.query_rows("local-project", dry_run_body.as_bytes());
    assert_eq!(
        dry_run.status,
        200,
        "dry run view status = {}, body = {}",
        dry_run.status,
        dry_run.body_str()
    );
    let dry_run_response: QueryResponse =
        serde_json::from_slice(&dry_run.body).expect("decode dry run view response");
    assert!(
        dry_run_response.total_rows == "0" && dry_run_response.schema.fields.len() == 2,
        "dry run view response = {dry_run_response:?}"
    );
}

// legacy: TestJobsQueryRejectsLegacySQLWithoutLeakingQueryText
#[test]
fn jobs_query_rejects_legacy_sql_without_leaking_query_text() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let body = r#"{"query":"SELECT token FROM secret_sensitive_table","useLegacySql":true}"#;
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        400,
        "legacy query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    assert!(
        query.body_str().contains("legacy SQL is not supported"),
        "legacy query error missing reason: {}",
        query.body_str()
    );
    assert!(
        !query.body_str().contains("secret_sensitive_table") && !query.body_str().contains("token"),
        "legacy query error leaked query text: {}",
        query.body_str()
    );
}

// legacy: TestJobsQueryUsesConfiguredDefaultLegacySQLWhenUseLegacySQLIsMissing
#[test]
fn jobs_query_uses_configured_default_legacy_sql_when_use_legacy_sql_is_missing() {
    let dir = tempdir();
    let server = Server::new(Config {
        project: "local-project".to_string(),
        location: "US".to_string(),
        storage_path: dir.to_string_lossy().into_owned(),
        default_legacy_sql: true,
        ..Default::default()
    });
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id FROM `local-project.analytics.people`\"}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        400,
        "default legacy query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    assert!(
        !query.body_str().contains("local-project.analytics.people"),
        "default legacy query error leaked query text: {}",
        query.body_str()
    );
}

// legacy: TestJobsQueryMaxResultsPagesResponseWithoutTruncatingPersistedResults
#[test]
fn jobs_query_max_results_pages_response_without_truncating_persisted_results() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id, name FROM `local-project.analytics.people` ORDER BY id\",\"useLegacySql\":false,\"maxResults\":1}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode query response");
    assert!(
        response.total_rows == "2" && response.page_token == "1" && response.rows.len() == 1,
        "paged query response = {response:?}"
    );

    let results = server.get_query_results(
        "local-project",
        &response.job_reference.job_id,
        &Query::parse(""),
    );
    assert_eq!(
        results.status,
        200,
        "results status = {}, body = {}",
        results.status,
        results.body_str()
    );
    let results_response: QueryResponse =
        serde_json::from_slice(&results.body).expect("decode results response");
    assert!(
        results_response.total_rows == "2"
            && results_response.rows.len() == 2
            && results_response.rows[1].f[1].v == json!("Grace"),
        "persisted results were truncated: {results_response:?}"
    );
}

// legacy: TestJobsQueryHonorsConfiguredMaxResultRows
#[test]
fn jobs_query_honors_configured_max_result_rows() {
    let dir = tempdir();
    let server = Server::new(Config {
        project: "local-project".to_string(),
        location: "US".to_string(),
        storage_path: dir.to_string_lossy().into_owned(),
        max_result_rows: 1,
        ..Default::default()
    });
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id, name FROM `local-project.analytics.people` ORDER BY id\",\"useLegacySql\":false}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode query response");
    assert!(
        response.total_rows == "2" && response.page_token == "1" && response.rows.len() == 1,
        "configured page response = {response:?}"
    );
}

// legacy: TestJobsQueryDryRunValidatesAndReturnsSchemaWithoutRows
#[test]
fn jobs_query_dry_run_validates_and_returns_schema_without_rows() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id, age FROM `local-project.analytics.people` WHERE age >= 30\",\"useLegacySql\":false,\"dryRun\":true}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "dry run status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode dry run response");
    assert!(
        response.kind == "bigquery#queryResponse"
            && response.job_complete
            && response.total_rows == "0"
            && response.rows.is_empty(),
        "dry run response = {response:?}"
    );
    assert!(
        response.schema.fields.len() == 2
            && response.schema.fields[0].name == "id"
            && response.schema.fields[1].name == "age",
        "dry run schema = {:?}",
        response.schema
    );

    let job = server.get_job("local-project", &response.job_reference.job_id);
    assert_eq!(
        job.status,
        200,
        "dry run job status = {}, body = {}",
        job.status,
        job.body_str()
    );
    let resource: JobResource = serde_json::from_slice(&job.body).expect("decode dry run job");
    assert!(
        resource.statistics.query.dry_run && resource.statistics.query.total_rows == "0",
        "dry run job statistics = {:?}",
        resource.statistics.query
    );
}

// legacy: TestJobsQuerySupportsNamedScalarQueryParameters
#[test]
fn jobs_query_supports_named_scalar_query_parameters() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{
		\"query\":\"SELECT id, name FROM `local-project.analytics.people` WHERE age >= @min_age AND active = @active ORDER BY id\",
		\"useLegacySql\":false,
		\"queryParameters\":[
			{\"name\":\"min_age\",\"parameterType\":{\"type\":\"INT64\"},\"parameterValue\":{\"value\":\"35\"}},
			{\"name\":\"active\",\"parameterType\":{\"type\":\"BOOL\"},\"parameterValue\":{\"value\":\"true\"}}
		]
	}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        200,
        "query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&query.body).expect("decode query response");
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "parameter query response = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("Ada"),
        "parameter filtered row = {:?}",
        response.rows[0]
    );
}

// legacy: TestJobsQueryRejectsMissingParameterWithoutLeakingQueryText
#[test]
fn jobs_query_rejects_missing_parameter_without_leaking_query_text() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"query\":\"SELECT id FROM `local-project.analytics.people` WHERE name = @secret_name\",\"useLegacySql\":false}";
    let query = server.query_rows("local-project", body.as_bytes());
    assert_eq!(
        query.status,
        400,
        "query status = {}, body = {}",
        query.status,
        query.body_str()
    );
    assert!(
        !query.body_str().contains("local-project.analytics.people"),
        "parameter error leaked query text: {}",
        query.body_str()
    );
}

// legacy: TestJobsQueryRejectsUnsupportedQueryWithoutLeakingQueryText
#[test]
fn jobs_query_rejects_unsupported_query_without_leaking_query_text() {
    let dir = tempdir();
    let server = Server::new(Config {
        project: "local-project".to_string(),
        storage_path: dir.to_string_lossy().into_owned(),
        ..Default::default()
    });

    let rec = server.query_rows(
        "local-project",
        br#"{"query":"DELETE FROM secret.dataset.table"}"#,
    );
    assert_eq!(
        rec.status,
        400,
        "status = {}, body = {}",
        rec.status,
        rec.body_str()
    );
    assert!(
        !rec.body_str().contains("secret.dataset.table"),
        "error response leaked query text: {}",
        rec.body_str()
    );
}

#[test]
fn concurrent_query_jobs_with_one_id_append_only_the_winners_result() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let candidate_ids = ["1", "2", "1", "2"];
    let requests = candidate_ids.map(|id| {
        json!({
            "jobReference": {"jobId": "retry_query"},
            "configuration": {"query": {
                "query": format!("SELECT id FROM `local-project.analytics.people` WHERE id = '{id}'"),
                "useLegacySql": false,
                "destinationTable": {"datasetId": "analytics", "tableId": "query_dest"},
                "writeDisposition": "WRITE_APPEND"
            }}
        }).to_string()
    });
    let start = std::sync::Barrier::new(requests.len());
    let responses = std::thread::scope(|scope| {
        let workers: Vec<_> = requests
            .iter()
            .map(|body| {
                scope.spawn(|| {
                    start.wait();
                    server.insert_job("local-project", body.as_bytes())
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut statuses: Vec<_> = responses.iter().map(|response| response.status).collect();
    statuses.sort();
    assert_eq!(statuses, [200, 409, 409, 409]);
    let winner = responses
        .iter()
        .position(|response| response.status == 200)
        .unwrap();
    let accepted = &responses[winner];
    let job: JobResource = serde_json::from_slice(&accepted.body).unwrap();
    assert_eq!(job.job_reference.job_id, "retry_query");
    assert!(job.status.error_result.is_none(), "{:?}", job.status);
    for response in responses.iter().filter(|response| response.status == 409) {
        let error: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(error["error"]["errors"][0]["reason"], "duplicate");
    }

    let reopened = new_server(&dir);
    let second = reopened.insert_job("local-project", requests[winner].as_bytes());
    assert_eq!(
        second.status,
        409,
        "retried query job with the same jobId must fail, body = {}",
        second.body_str()
    );
    assert!(
        second
            .body_str()
            .contains("Already Exists: Job local-project:retry_query"),
        "retried query job error should report already exists, body = {}",
        second.body_str()
    );

    let stored = reopened.get_job("local-project", "retry_query");
    assert_eq!(stored.status, 200);
    let stored: serde_json::Value = serde_json::from_slice(&stored.body).unwrap();
    assert_eq!(stored, json!(job));
    let results = reopened.get_query_results("local-project", "retry_query", &Query::default());
    assert_eq!(results.status, 200);
    let result: QueryResponse = serde_json::from_slice(&results.body).unwrap();
    assert_eq!(result.total_rows, "1");
    assert_eq!(result.rows[0].f[0].v, candidate_ids[winner]);

    let rows = reopened.list_rows(
        "local-project",
        "analytics",
        "query_dest",
        &Query::parse(""),
    );
    assert_eq!(rows.status, 200);
    let row_list: devcloud_bigquery::model::TableDataListResponse =
        serde_json::from_slice(&rows.body).expect("decode destination rows after retry");
    assert_eq!(
        row_list.total_rows, "1",
        "retried jobId must not duplicate the destination-table rows, rows = {row_list:?}"
    );
    assert_eq!(row_list.rows[0].f[0].v, candidate_ids[winner]);
}

#[test]
fn immediate_query_releases_invalid_sql_but_keeps_a_partially_written_destination() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    let reference = JobReference {
        job_id: "immediate".into(),
        project_id: "ignored-by-the-direct-rust-api".into(),
        ..Default::default()
    };
    let submit = |server: &Server, sql: &str| {
        let config: QueryJobConfiguration = serde_json::from_value(json!({
            "query": sql,
            "destinationTable": {"datasetId":"analytics", "tableId":"dest"},
            "writeDisposition": "WRITE_APPEND"
        }))
        .unwrap();
        server.create_query_job(
            "local-project",
            &reference,
            config,
            None,
            false,
            false,
            false,
        )
    };
    assert!(submit(&server, "unsupported").is_err());
    assert_eq!(server.get_job("local-project", "immediate").status, 404);

    // The append succeeds, then writing the history-reset marker fails.
    let marker = server
        .table_dir("local-project", "analytics", "dest")
        .join("rows-history-reset");
    std::fs::create_dir_all(&marker).unwrap();
    let query = "SELECT 7 AS value";
    assert_eq!(submit(&server, query).unwrap_err(), "internal error");
    std::fs::remove_dir(&marker).unwrap();
    let reopened = new_server(&dir);
    assert_eq!(
        submit(&reopened, query).unwrap_err(),
        "already exists: job local-project:immediate"
    );
    let stored = reopened
        .read_query_job("local-project", "immediate")
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.job.status.error_result.unwrap().reason,
        "backendError"
    );
    assert!(stored.job.configuration.query.query.is_empty());
    let rows = reopened
        .read_rows("local-project", "analytics", "dest")
        .unwrap();
    assert_eq!(rows.len(), 1);
}

#[test]
fn model_storage_failure_is_reported_without_repeating_the_model_write() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    let weights_path = server.model_weights_path("local-project", "analytics", "trained");
    std::fs::create_dir_all(&weights_path).unwrap();
    let query = "CREATE OR REPLACE MODEL `local-project.analytics.trained` OPTIONS(model_type='LINEAR_REG', input_label_cols=['y'], l2_reg=1) AS SELECT 1 AS x, 2 AS y";
    let request = json!({"query": query, "useLegacySql": false});
    let response = server.query_rows("local-project", request.to_string().as_bytes());
    assert_eq!(response.status, 500, "{}", response.body_str());
    assert!(server
        .read_model("local-project", "analytics", "trained")
        .unwrap()
        .is_some());
    let jobs = server.read_query_job_records("local-project").unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].job.status.error_result.as_ref().unwrap().reason,
        "backendError"
    );
    assert!(jobs[0].job.configuration.query.query.is_empty());
    std::fs::remove_dir(&weights_path).unwrap();
    let retry = json!({
        "jobReference": jobs[0].job.job_reference,
        "configuration": {"query": request},
    });
    assert_eq!(
        server
            .insert_job("local-project", retry.to_string().as_bytes())
            .status,
        409
    );
    assert!(!weights_path.exists());
}

#[test]
fn a_view_cannot_execute_model_ddl_while_serving_a_select() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    let view = json!({
        "tableReference": {"tableId": "model_view"},
        "type": "VIEW",
        "view": {"query": "CREATE MODEL `local-project.analytics.hidden` OPTIONS(model_type='LINEAR_REG', input_label_cols=['y'], l2_reg=1) AS SELECT 1 AS x, 2 AS y", "useLegacySql": false}
    });
    let created = server.create_table("local-project", "analytics", view.to_string().as_bytes());
    assert_eq!(created.status, 200, "{}", created.body_str());
    let select = json!({"query": "SELECT * FROM `local-project.analytics.model_view`", "useLegacySql": false});
    let response = server.query_rows("local-project", select.to_string().as_bytes());
    assert_eq!(response.status, 400);
    assert!(server
        .read_model("local-project", "analytics", "hidden")
        .unwrap()
        .is_none());
    assert!(server
        .read_query_job_records("local-project")
        .unwrap()
        .is_empty());
}

// --- minimal tempdir --------------------------------------------------------

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut dir = std::env::temp_dir();
    dir.push(format!("devcloud-bq-jq-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}
