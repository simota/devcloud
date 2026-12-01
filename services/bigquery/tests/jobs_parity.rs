//! 1:1 port of the job tests in `internal/services/bigquery/jobs_test.rs`,
//! including the copy-job tests (`TestJobsInsertCopyJob*`) that exercise
//! `job_load_extract.rs`.
//!
//! The legacy tests drive `server.routes().ServeHTTP`; these call the job
//! handlers with the already-routed parameters — same scenarios, same
//! expected statuses and JSON. The routing layer itself is covered by
//! `server_parity.rs` / `iam_parity.rs`.

use devcloud_bigquery::model::{
    JobCancelResponse, JobResource, JobsListResponse, QueryResponse, TableDataListResponse,
    TableResource,
};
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

fn insert_query_job_for_test(server: &Server, project_id: &str, job_id: &str) {
    let body = format!(
        "{{\"jobReference\":{{\"jobId\":\"{job_id}\",\"location\":\"US\"}},\"configuration\":{{\"query\":{{\"query\":\"SELECT id, age FROM `{project_id}.analytics.people` WHERE age >= 30 ORDER BY id\",\"useLegacySql\":false}}}}}}"
    );
    let response = server.insert_job(project_id, body.as_bytes());
    assert_eq!(
        response.status,
        200,
        "insert query job status = {}, body = {}",
        response.status,
        response.body_str()
    );
}

// legacy: TestJobsInsertQueryJobCanOverrideDefaultLegacySQL
#[test]
fn jobs_insert_query_job_can_override_default_legacy_sql() {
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
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"jobReference\":{\"jobId\":\"standard_sql_job\",\"location\":\"US\"},\"configuration\":{\"query\":{\"query\":\"SELECT id FROM `local-project.analytics.people` ORDER BY id\",\"useLegacySql\":false}}}";
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "insert status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let raw_job: serde_json::Value = serde_json::from_slice(&insert.body).expect("decode raw job");
    for field in ["creationTime", "startTime", "endTime"] {
        assert!(
            raw_job["statistics"][field].is_string(),
            "statistics.{field} = {:?}, want JSON string",
            raw_job["statistics"][field]
        );
    }
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode job");
    assert!(
        job.job_reference.job_id == "standard_sql_job"
            && job.configuration.query.use_legacy_sql == Some(false),
        "job query configuration = {:?}",
        job.configuration.query
    );
}

// legacy: TestJobsInsertQueryJobPersistsNamedQueryParameters
#[test]
fn jobs_insert_query_job_persists_named_query_parameters() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{
		\"jobReference\":{\"jobId\":\"parameterized_query\",\"location\":\"US\"},
		\"configuration\":{\"query\":{
			\"query\":\"SELECT id FROM `local-project.analytics.people` WHERE name = @name\",
			\"useLegacySql\":false,
			\"queryParameters\":[{\"name\":\"name\",\"parameterType\":{\"type\":\"STRING\"},\"parameterValue\":{\"value\":\"Grace\"}}]
		}}
	}";
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "insert status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode job");
    assert!(
        job.configuration.query.query_parameters.len() == 1
            && job.configuration.query.query_parameters[0].name == "name",
        "query parameters were not persisted: {:?}",
        job.configuration.query.query_parameters
    );

    let results =
        server.get_query_results("local-project", "parameterized_query", &Query::parse(""));
    assert_eq!(
        results.status,
        200,
        "results status = {}, body = {}",
        results.status,
        results.body_str()
    );
    let response: QueryResponse = serde_json::from_slice(&results.body).expect("decode results");
    assert!(
        response.total_rows == "1"
            && response.rows.len() == 1
            && response.rows[0].f[0].v == json!("2"),
        "parameterized job results = {response:?}"
    );
}

// legacy: TestJobsInsertQueryJobPersistsResults
#[test]
fn jobs_insert_query_job_persists_results() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"jobReference\":{\"jobId\":\"job_123\",\"location\":\"US\"},\"configuration\":{\"query\":{\"query\":\"SELECT id, age FROM `local-project.analytics.people` WHERE age >= 30 ORDER BY id\",\"useLegacySql\":false}}}";
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "insert status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode job");
    assert!(
        job.kind == "bigquery#job"
            && job.job_reference.job_id == "job_123"
            && job.status.state == "DONE",
        "job = {job:?}"
    );
    assert_eq!(
        job.statistics.query.total_rows, "2",
        "job statistics = {:?}",
        job.statistics
    );

    let get = server.get_job("local-project", "job_123");
    assert!(
        get.status == 200 && get.body_str().contains("\"jobId\":\"job_123\""),
        "get status/body = {} {}",
        get.status,
        get.body_str()
    );

    let results = server.get_query_results("local-project", "job_123", &Query::parse(""));
    assert_eq!(
        results.status,
        200,
        "results status = {}, body = {}",
        results.status,
        results.body_str()
    );
    let response: QueryResponse = serde_json::from_slice(&results.body).expect("decode results");
    assert!(
        response.total_rows == "2" && response.rows.len() == 2,
        "results response = {response:?}"
    );
}

// legacy: TestJobsInsertQueryJobDryRunPersistsSchemaOnly
#[test]
fn jobs_insert_query_job_dry_run_persists_schema_only() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"jobReference\":{\"jobId\":\"dry_run_job\",\"location\":\"US\"},\"configuration\":{\"dryRun\":true,\"query\":{\"query\":\"SELECT COUNT(*) AS total FROM `local-project.analytics.people`\",\"useLegacySql\":false}}}";
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "dry run insert status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode dry run job");
    assert!(
        job.configuration.dry_run
            && job.statistics.query.dry_run
            && job.statistics.query.total_rows == "0",
        "dry run job = {job:?}"
    );

    let results = server.get_query_results("local-project", "dry_run_job", &Query::parse(""));
    assert_eq!(
        results.status,
        200,
        "dry run results status = {}, body = {}",
        results.status,
        results.body_str()
    );
    let response: QueryResponse =
        serde_json::from_slice(&results.body).expect("decode dry run results");
    assert!(
        response.total_rows == "0"
            && response.rows.is_empty()
            && response.schema.fields.len() == 1
            && response.schema.fields[0].name == "total",
        "dry run results = {response:?}"
    );
}

// legacy: TestJobsInsertQueryJobWritesDestinationTable
#[test]
fn jobs_insert_query_job_writes_destination_table() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = "{\"jobReference\":{\"jobId\":\"query_to_table\",\"location\":\"US\"},\"configuration\":{\"query\":{\"query\":\"SELECT id, age FROM `local-project.analytics.people` WHERE age >= 30 ORDER BY id\",\"useLegacySql\":false,\"destinationTable\":{\"datasetId\":\"analytics\",\"tableId\":\"people_query\"},\"createDisposition\":\"CREATE_IF_NEEDED\",\"writeDisposition\":\"WRITE_TRUNCATE\"}}}";
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "query destination status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource =
        serde_json::from_slice(&insert.body).expect("decode query destination job");
    assert!(
        job.configuration.query.destination_table.table_id == "people_query"
            && job.statistics.query.total_rows == "2",
        "query destination job = {job:?}"
    );

    let table_rec = server.get_table("local-project", "analytics", "people_query");
    assert_eq!(
        table_rec.status,
        200,
        "destination table status = {}, body = {}",
        table_rec.status,
        table_rec.body_str()
    );
    let table: TableResource =
        serde_json::from_slice(&table_rec.body).expect("decode destination table");
    assert!(
        table.num_rows == "2"
            && table.schema.fields.len() == 2
            && table.schema.fields[0].name == "id"
            && table.schema.fields[1].name == "age",
        "destination table = {table:?}"
    );

    let rows = server.list_rows(
        "local-project",
        "analytics",
        "people_query",
        &Query::parse(""),
    );
    let row_list: TableDataListResponse =
        serde_json::from_slice(&rows.body).expect("decode query destination rows");
    assert!(
        row_list.total_rows == "2"
            && row_list.rows.len() == 2
            && row_list.rows[0].f[0].v == json!("1")
            && row_list.rows[0].f[1].v == json!("37"),
        "query destination rows = {row_list:?}"
    );
}

// legacy: TestJobsInsertQueryJobHonorsDestinationDispositions
#[test]
fn jobs_insert_query_job_honors_destination_dispositions() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let create_never_body = "{\"configuration\":{\"query\":{\"query\":\"SELECT id FROM `local-project.analytics.people`\",\"useLegacySql\":false,\"destinationTable\":{\"datasetId\":\"analytics\",\"tableId\":\"missing\"},\"createDisposition\":\"CREATE_NEVER\"}}}";
    let create_never = server.insert_job("local-project", create_never_body.as_bytes());
    let failed = assert_failed_job(&server, &create_never, "notFound");
    let results = server.get_query_results(
        "local-project",
        &failed.job_reference.job_id,
        &Query::parse(""),
    );
    assert_eq!(results.status, 404, "{}", results.body_str());

    let first_body = "{\"jobReference\":{\"jobId\":\"query_write_empty_first\"},\"configuration\":{\"query\":{\"query\":\"SELECT id, age FROM `local-project.analytics.people`\",\"useLegacySql\":false,\"destinationTable\":{\"datasetId\":\"analytics\",\"tableId\":\"query_disposition\"},\"writeDisposition\":\"WRITE_EMPTY\"}}}";
    let first = server.insert_job("local-project", first_body.as_bytes());
    assert_eq!(
        first.status,
        200,
        "first WRITE_EMPTY status = {}, body = {}",
        first.status,
        first.body_str()
    );

    let write_empty_again_body = "{\"configuration\":{\"query\":{\"query\":\"SELECT id, age FROM `local-project.analytics.people`\",\"useLegacySql\":false,\"destinationTable\":{\"datasetId\":\"analytics\",\"tableId\":\"query_disposition\"},\"writeDisposition\":\"WRITE_EMPTY\"}}}";
    let write_empty_again = server.insert_job("local-project", write_empty_again_body.as_bytes());
    assert_failed_job(&server, &write_empty_again, "invalidQuery");

    let append_body = "{\"jobReference\":{\"jobId\":\"query_append\"},\"configuration\":{\"query\":{\"query\":\"SELECT id, age FROM `local-project.analytics.people`\",\"useLegacySql\":false,\"destinationTable\":{\"datasetId\":\"analytics\",\"tableId\":\"query_disposition\"},\"writeDisposition\":\"WRITE_APPEND\"}}}";
    let append_rec = server.insert_job("local-project", append_body.as_bytes());
    assert_eq!(
        append_rec.status,
        200,
        "WRITE_APPEND status = {}, body = {}",
        append_rec.status,
        append_rec.body_str()
    );

    let rows = server.list_rows(
        "local-project",
        "analytics",
        "query_disposition",
        &Query::parse(""),
    );
    let row_list: TableDataListResponse =
        serde_json::from_slice(&rows.body).expect("decode disposition rows");
    assert!(
        row_list.total_rows == "4" && row_list.rows.len() == 4,
        "disposition rows = {row_list:?}"
    );
}

// legacy: TestJobsListCancelAndDeleteMetadata
#[test]
fn jobs_list_cancel_and_delete_metadata() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");
    insert_query_job_for_test(&server, "local-project", "job_a");
    insert_query_job_for_test(&server, "local-project", "job_b");

    let list = server.list_jobs("local-project", &Query::parse("maxResults=1"));
    assert_eq!(
        list.status,
        200,
        "list status = {}, body = {}",
        list.status,
        list.body_str()
    );
    let list_response: JobsListResponse = serde_json::from_slice(&list.body).expect("decode list");
    assert!(
        list_response.kind == "bigquery#jobList"
            && list_response.next_page_token == "1"
            && list_response.jobs.len() == 1
            && list_response.jobs[0].job_reference.job_id == "job_a",
        "list response = {list_response:?}"
    );

    let cancel = server.cancel_job("local-project", "job_a");
    assert_eq!(
        cancel.status,
        200,
        "cancel status = {}, body = {}",
        cancel.status,
        cancel.body_str()
    );
    let cancel_response: JobCancelResponse =
        serde_json::from_slice(&cancel.body).expect("decode cancel");
    assert!(
        cancel_response.kind == "bigquery#jobCancelResponse"
            && cancel_response.job.status.state == "DONE",
        "cancel response = {cancel_response:?}"
    );

    // legacy DELETEs /jobs/job_a/delete (custom verb) ...
    let delete = server.delete_job_metadata("local-project", "job_a");
    assert_eq!(
        delete.status,
        204,
        "delete status = {}, body = {}",
        delete.status,
        delete.body_str()
    );
    let missing = server.get_job("local-project", "job_a");
    assert_eq!(
        missing.status,
        404,
        "missing status = {}, body = {}",
        missing.status,
        missing.body_str()
    );

    // ... and the standard DELETE /jobs/job_b; both route to the same handler.
    let delete_standard = server.delete_job_metadata("local-project", "job_b");
    assert_eq!(
        delete_standard.status,
        204,
        "standard delete status = {}, body = {}",
        delete_standard.status,
        delete_standard.body_str()
    );
    let missing_standard = server.get_job("local-project", "job_b");
    assert_eq!(
        missing_standard.status,
        404,
        "standard missing status = {}, body = {}",
        missing_standard.status,
        missing_standard.body_str()
    );
}

#[test]
fn jobs_list_honours_state_filter() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");
    insert_query_job_for_test(&server, "local-project", "job_a");
    insert_query_job_for_test(&server, "local-project", "job_b");

    let listed = |query: &str| -> Vec<String> {
        let list = server.list_jobs("local-project", &Query::parse(query));
        assert_eq!(list.status, 200, "{query}: {}", list.body_str());
        let response: JobsListResponse = serde_json::from_slice(&list.body).expect("decode list");
        response
            .jobs
            .iter()
            .map(|job| job.job_reference.job_id.clone())
            .collect()
    };
    assert!(listed("stateFilter=running").is_empty());
    assert!(listed("stateFilter=pending&stateFilter=running").is_empty());
    assert_eq!(listed("stateFilter=done"), ["job_a", "job_b"]);
    assert_eq!(
        listed("stateFilter=running&stateFilter=done"),
        ["job_a", "job_b"]
    );
    assert_eq!(listed(""), ["job_a", "job_b"]);
    assert!(listed("stateFilter=running&maxResults=1").is_empty());

    let invalid = server.list_jobs("local-project", &Query::parse("stateFilter=finished"));
    assert_eq!(invalid.status, 400, "{}", invalid.body_str());
}

// legacy: TestJobsInsertCopyJobCopiesTableMetadataAndRows
#[test]
fn jobs_insert_copy_job_copies_table_metadata_and_rows() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let body = r#"{"jobReference":{"jobId":"copy_people","location":"US"},"configuration":{"copy":{"sourceTable":{"projectId":"local-project","datasetId":"analytics","tableId":"people"},"destinationTable":{"projectId":"local-project","datasetId":"analytics","tableId":"people_copy"},"createDisposition":"CREATE_IF_NEEDED","writeDisposition":"WRITE_TRUNCATE"}}}"#;
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "copy job status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode copy job");
    assert!(
        job.kind == "bigquery#job"
            && job.job_reference.job_id == "copy_people"
            && job.status.state == "DONE",
        "copy job = {job:?}"
    );
    assert_eq!(
        job.configuration.copy.destination_table.table_id, "people_copy",
        "copy configuration = {:?}",
        job.configuration.copy
    );

    let table_rec = server.get_table("local-project", "analytics", "people_copy");
    assert_eq!(
        table_rec.status,
        200,
        "copied table status = {}, body = {}",
        table_rec.status,
        table_rec.body_str()
    );
    let table: TableResource =
        serde_json::from_slice(&table_rec.body).expect("decode copied table");
    assert!(
        table.table_reference.table_id == "people_copy"
            && table.num_rows == "2"
            && table.schema.fields.len() == 4,
        "copied table = {table:?}"
    );

    let rows = server.list_rows(
        "local-project",
        "analytics",
        "people_copy",
        &Query::parse(""),
    );
    let row_list: TableDataListResponse =
        serde_json::from_slice(&rows.body).expect("decode copied rows");
    assert!(
        row_list.total_rows == "2"
            && row_list.rows.len() == 2
            && row_list.rows[0].f[1].v == json!("Ada"),
        "copied rows = {row_list:?}"
    );
}

// legacy: TestJobsInsertCopyJobCopiesMultipleSourceTables
#[test]
fn jobs_insert_copy_job_copies_multiple_source_tables() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people_a");
    create_table_for_test(&server, "local-project", "analytics", "people_b");
    insert_rows_for_test(&server, "local-project", "analytics", "people_a");
    insert_rows_for_test(&server, "local-project", "analytics", "people_b");

    let body = r#"{"jobReference":{"jobId":"copy_many_people","location":"US"},"configuration":{"copy":{"sourceTables":[{"projectId":"local-project","datasetId":"analytics","tableId":"people_a"},{"projectId":"local-project","datasetId":"analytics","tableId":"people_b"}],"destinationTable":{"projectId":"local-project","datasetId":"analytics","tableId":"people_many"},"createDisposition":"CREATE_IF_NEEDED","writeDisposition":"WRITE_TRUNCATE"}}}"#;
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(
        insert.status,
        200,
        "copy job status = {}, body = {}",
        insert.status,
        insert.body_str()
    );
    let job: JobResource = serde_json::from_slice(&insert.body).expect("decode copy job");
    assert!(
        job.configuration.copy.source_tables.len() == 2
            && job.configuration.copy.destination_table.table_id == "people_many",
        "copy configuration = {:?}",
        job.configuration.copy
    );

    let rows = server.list_rows(
        "local-project",
        "analytics",
        "people_many",
        &Query::parse(""),
    );
    let row_list: TableDataListResponse =
        serde_json::from_slice(&rows.body).expect("decode copied rows");
    assert!(
        row_list.total_rows == "4" && row_list.rows.len() == 4,
        "copied rows = {row_list:?}"
    );
}

// legacy: TestJobsInsertCopyJobHonorsCreateNeverAndWriteEmpty
#[test]
fn jobs_insert_copy_job_honors_create_never_and_write_empty() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let create_never_body = r#"{"configuration":{"copy":{"sourceTable":{"datasetId":"analytics","tableId":"people"},"destinationTable":{"datasetId":"analytics","tableId":"missing"},"createDisposition":"CREATE_NEVER"}}}"#;
    let create_never = server.insert_job("local-project", create_never_body.as_bytes());
    assert_failed_job(&server, &create_never, "notFound");

    create_table_for_test(&server, "local-project", "analytics", "occupied");
    insert_rows_for_test(&server, "local-project", "analytics", "occupied");
    let write_empty_body = r#"{"configuration":{"copy":{"sourceTable":{"datasetId":"analytics","tableId":"people"},"destinationTable":{"datasetId":"analytics","tableId":"occupied"},"writeDisposition":"WRITE_EMPTY"}}}"#;
    let write_empty = server.insert_job("local-project", write_empty_body.as_bytes());
    assert_failed_job(&server, &write_empty, "invalid");
}

/// jobs.insert accepted the job (HTTP 200) and it ended DONE with
/// `status.errorResult.reason == reason`, readable again through jobs.get.
fn assert_failed_job(
    server: &Server,
    response: &devcloud_bigquery::responses::ApiResponse,
    reason: &str,
) -> JobResource {
    assert_eq!(response.status, 200, "body = {}", response.body_str());
    let job: JobResource = serde_json::from_slice(&response.body).expect("decode failed job");
    assert_eq!(job.status.state, "DONE");
    let error = job.status.error_result.clone().expect("errorResult");
    assert_eq!(error.reason, reason, "errorResult = {error:?}");
    assert_eq!(job.status.errors, vec![error]);
    let stored = server.get_job("local-project", &job.job_reference.job_id);
    assert_eq!(stored.status, 200, "jobs.get body = {}", stored.body_str());
    let stored: JobResource = serde_json::from_slice(&stored.body).expect("decode jobs.get");
    assert_eq!(stored.status.error_result, job.status.error_result);
    job
}

#[test]
fn jobs_insert_copy_job_write_truncate_keeps_destination_partitioning_and_clustering() {
    use devcloud_bigquery::routes::{handle, Request};

    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    let schema = r#"{"fields":[{"name":"id","type":"STRING","mode":"REQUIRED"},{"name":"load_date","type":"DATE"},{"name":"region","type":"STRING"}]}"#;
    let create = |table_id: &str, extra: &str| {
        let body =
            format!(r#"{{"tableReference":{{"tableId":"{table_id}"}},"schema":{schema}{extra}}}"#);
        let response = server.create_table("local-project", "analytics", body.as_bytes());
        assert_eq!(response.status, 200, "{}", response.body_str());
    };
    create(
        "events",
        r#","description":"partitioned events","labels":{"team":"data"},"timePartitioning":{"type":"DAY","field":"load_date"},"clustering":{"fields":["region"]}"#,
    );
    create("events_staging", "");
    for (table_id, rows) in [
        (
            "events",
            r#"{"rows":[{"json":{"id":"old","load_date":"2024-01-01","region":"eu"}}]}"#,
        ),
        (
            "events_staging",
            r#"{"rows":[{"json":{"id":"a","load_date":"2024-02-01","region":"us"}},{"json":{"id":"b","load_date":"2024-02-02","region":"ap"}}]}"#,
        ),
    ] {
        let response = server.insert_rows("local-project", "analytics", table_id, rows.as_bytes());
        assert_eq!(response.status, 200, "{}", response.body_str());
    }

    let body = r#"{"jobReference":{"jobId":"copy_events_truncate","location":"US"},"configuration":{"copy":{"sourceTable":{"datasetId":"analytics","tableId":"events_staging"},"destinationTable":{"datasetId":"analytics","tableId":"events"},"createDisposition":"CREATE_NEVER","writeDisposition":"WRITE_TRUNCATE"}}}"#;
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_eq!(insert.status, 200, "{}", insert.body_str());

    let fetched = handle(
        &server,
        &Request::new(
            "GET",
            "/bigquery/v2/projects/local-project/jobs/copy_events_truncate?location=US",
            b"",
        ),
    );
    assert_eq!(fetched.status, 200, "{}", fetched.body_str());
    let job: JobResource = serde_json::from_slice(&fetched.body).expect("decode jobs.get");
    assert_eq!(job.status.state, "DONE");
    assert!(job.status.error_result.is_none(), "job = {job:?}");
    assert_eq!(job.job_reference.location, "US");

    let table: TableResource = serde_json::from_slice(
        &server
            .get_table("local-project", "analytics", "events")
            .body,
    )
    .expect("decode destination table");
    let partitioning = table
        .time_partitioning
        .as_ref()
        .expect("timePartitioning kept");
    assert_eq!(
        (
            partitioning.partition_type.as_str(),
            partitioning.field.as_str()
        ),
        ("DAY", "load_date")
    );
    assert_eq!(
        table.clustering.as_ref().map(|c| c.fields.clone()),
        Some(vec!["region".to_string()])
    );
    assert_eq!(table.description, "partitioned events");
    assert_eq!(
        table
            .labels
            .as_ref()
            .and_then(|labels| labels.get("team"))
            .map(String::as_str),
        Some("data")
    );
    assert_eq!(table.num_rows, "2");
    let rows: TableDataListResponse = serde_json::from_slice(
        &server
            .list_rows("local-project", "analytics", "events", &Query::parse(""))
            .body,
    )
    .expect("decode destination rows");
    let ids: Vec<_> = rows.rows.iter().map(|row| row.f[0].v.clone()).collect();
    assert_eq!(ids, vec![json!("a"), json!("b")]);
}

#[test]
fn jobs_get_returns_failed_copy_job_with_location() {
    use devcloud_bigquery::routes::{handle, Request};

    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    let body = r#"{"jobReference":{"jobId":"copy_missing_source","location":"US"},"configuration":{"copy":{"sourceTable":{"datasetId":"analytics","tableId":"nope"},"destinationTable":{"datasetId":"analytics","tableId":"dest"}}}}"#;
    let insert = server.insert_job("local-project", body.as_bytes());
    assert_failed_job(&server, &insert, "notFound");
    for location in ["US", "EU"] {
        let fetched = handle(
            &server,
            &Request::new(
                "GET",
                &format!(
                    "/bigquery/v2/projects/local-project/jobs/copy_missing_source?location={location}"
                ),
                b"",
            ),
        );
        assert_eq!(fetched.status, 200, "{}", fetched.body_str());
        let job: JobResource = serde_json::from_slice(&fetched.body).unwrap();
        assert_eq!(job.job_reference.location, "US");
        assert!(
            job.status
                .error_result
                .as_ref()
                .is_some_and(|error| error.message.contains("analytics.nope")),
            "job = {job:?}"
        );
    }
    assert_eq!(
        server
            .get_table("local-project", "analytics", "dest")
            .status,
        404
    );
}

// --- minimal tempdir --------------------------------------------------------

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut dir = std::env::temp_dir();
    dir.push(format!("devcloud-bq-jobs-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

fn assert_job_get_rejects_host_path(absolute: bool) {
    use devcloud_bigquery::routes::{handle, Request};

    let dir = tempdir();
    let server = new_server(&dir.join("store"));
    // A synthetic persisted record outside the configured BigQuery storage root.
    let outside = dir.join("outside.json");
    let payload = br#"{"job":{"id":"outside-job-sentinel"}}"#;
    std::fs::write(&outside, payload).unwrap();
    let ordinary = server.query_job_path("local-project", "ordinary_job");
    std::fs::create_dir_all(ordinary.parent().unwrap()).unwrap();
    std::fs::write(&ordinary, br#"{"job":{"id":"ordinary_job"}}"#).unwrap();
    let id = if absolute {
        outside.with_extension("").to_string_lossy().into_owned()
    } else {
        "../../../../outside".to_string()
    };
    let escaped = id.replace('/', "%2F");
    let response = handle(
        &server,
        &Request::new(
            "GET",
            &format!("/bigquery/v2/projects/local-project/jobs/{escaped}"),
            b"",
        ),
    );
    assert_eq!(response.status, 400, "host path must not be read as a job");
    let error: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(error["error"]["code"], 400);
    assert_eq!(error["error"]["errors"][0]["reason"], "invalid");
    assert!(!response.body_str().contains("outside-job-sentinel"));
    assert_eq!(std::fs::read(&outside).unwrap(), payload);
    assert_eq!(server.get_job("local-project", "ordinary_job").status, 200);
    assert_eq!(server.get_job("local-project", "missing_job").status, 404);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn job_get_rejects_percent_encoded_absolute_path() {
    assert_job_get_rejects_host_path(true);
}

#[test]
fn job_get_rejects_percent_encoded_parent_traversal() {
    assert_job_get_rejects_host_path(false);
}
