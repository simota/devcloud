//! 1:1 port of `internal/services/bigquery/query_sql_test.rs`.
//!
//! The legacy tests drive the `/queries` endpoint through `server.routes()`; the
//! HTTP layer and the table/tabledata handlers arrive in parts 3–4, so these
//! call `Server::create_query_job` with the exact arguments the legacy `queryRows`
//! handler passes (`maxResults` 0, `includeConfiguration` false, dry-run
//! false, effective legacy SQL false) and seed the same fixtures through the
//! storage layer that `createTableForTest`/`insertRowsForTest` produce over
//! HTTP. Assertions compare the same response fields; cell values are
//! compared as JSON values (the legacy tests decode the response body, so its
//! `"2"` / `float64(31)` expectations are the decoded forms of the same JSON).

use std::collections::BTreeMap;

use devcloud_bigquery::model::{
    JobReference, JobResource, QueryJobConfiguration, QueryJobRecord, QueryResponse, RawJson,
    StoredRow, TableFieldSchema, TableReference, TableResource, TableSchema,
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

/// legacy `createTableForTest` writes the table over HTTP; the table handlers are
/// part 3, so the equivalent resource goes straight through the storage layer.
fn create_table_for_test(server: &Server, project_id: &str, dataset_id: &str, table_id: &str) {
    let field = |name: &str, field_type: &str, mode: &str| TableFieldSchema {
        name: name.to_string(),
        field_type: field_type.to_string(),
        mode: mode.to_string(),
        ..Default::default()
    };
    let table = TableResource {
        kind: "bigquery#table".to_string(),
        id: format!("{project_id}:{dataset_id}.{table_id}"),
        table_reference: TableReference {
            project_id: project_id.to_string(),
            dataset_id: dataset_id.to_string(),
            table_id: table_id.to_string(),
        },
        table_type: "TABLE".to_string(),
        schema: TableSchema {
            fields: vec![
                field("id", "STRING", "REQUIRED"),
                field("name", "STRING", ""),
                field("age", "INTEGER", ""),
                field("active", "BOOLEAN", ""),
            ],
        },
        ..Default::default()
    };
    server.write_table(&table).expect("write table");
}

fn raw(value: &str) -> RawJson {
    serde_json::value::RawValue::from_string(value.to_string()).expect("valid raw json")
}

fn stored_row(insert_id: &str, values: &[(&str, &str)]) -> StoredRow {
    let mut json: BTreeMap<String, RawJson> = BTreeMap::new();
    for (key, value) in values {
        json.insert((*key).to_string(), raw(value));
    }
    StoredRow {
        insert_id: insert_id.to_string(),
        json,
        inserted_at: String::new(),
    }
}

/// legacy `insertRowsForTest` (insertAll over HTTP) stores exactly these raw
/// values in the streaming buffer.
fn insert_rows_for_test(server: &Server, project_id: &str, dataset_id: &str, table_id: &str) {
    server
        .append_rows(
            project_id,
            dataset_id,
            table_id,
            &[
                stored_row(
                    "row-1",
                    &[
                        ("id", "\"1\""),
                        ("name", "\"Ada\""),
                        ("age", "37"),
                        ("active", "true"),
                    ],
                ),
                stored_row(
                    "row-2",
                    &[
                        ("id", "\"2\""),
                        ("name", "\"Grace\""),
                        ("age", "31"),
                        ("active", "true"),
                    ],
                ),
            ],
        )
        .expect("insert rows");
}

/// The legacy tests POST `{"query": ..., "useLegacySql": false}` to `/queries`;
/// the handler calls `createQueryJob(project, ref{}, config{Query}, 0, false,
/// false, false)` and returns `job.Response`.
fn run_query(server: &Server, query: &str) -> Result<QueryJobRecord, String> {
    server.create_query_job(
        "local-project",
        &JobReference::default(),
        QueryJobConfiguration {
            query: query.to_string(),
            use_legacy_sql: Some(false),
            ..Default::default()
        },
        None,
        false,
        false,
        false,
    )
}

// legacy: TestJobsQuerySupportsLimitOffset
#[test]
fn jobs_query_supports_limit_offset() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT id, name FROM `local-project.analytics.people` ORDER BY id LIMIT 1 OFFSET 1",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("2") && response.rows[0].f[1].v == json!("Grace"),
        "offset row = {:?}",
        response.rows[0]
    );
}

// legacy: TestJobsQuerySupportsOrderByDesc
#[test]
fn jobs_query_supports_order_by_desc() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT id, age FROM `local-project.analytics.people` ORDER BY age DESC",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "2" && response.rows.len() == 2,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("37"),
        "desc first row = {:?}",
        response.rows[0]
    );
    assert!(
        response.rows[1].f[0].v == json!("2") && response.rows[1].f[1].v == json!("31"),
        "desc second row = {:?}",
        response.rows[1]
    );
}

// legacy: TestJobsQuerySupportsWhereAndComparisons
#[test]
fn jobs_query_supports_where_and_comparisons() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT id, name FROM `local-project.analytics.people` WHERE age >= 30 AND active = true AND id != '2'",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("Ada"),
        "filtered row = {:?}",
        response.rows[0]
    );
}

// legacy: TestJobsQuerySupportsOrWhere
#[test]
fn jobs_query_supports_or_where() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT id, name FROM `local-project.analytics.people` WHERE name = 'Ada' OR age < 35 ORDER BY id",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "2" && response.rows.len() == 2,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("Ada"),
        "first OR row = {:?}",
        response.rows[0]
    );
    assert!(
        response.rows[1].f[0].v == json!("2") && response.rows[1].f[1].v == json!("Grace"),
        "second OR row = {:?}",
        response.rows[1]
    );
}

// legacy: TestJobsQuerySupportsNotWhere
#[test]
fn jobs_query_supports_not_where() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT id, name FROM `local-project.analytics.people` WHERE NOT name = 'Grace' AND NOT age < 35",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("1") && response.rows[0].f[1].v == json!("Ada"),
        "NOT filtered row = {:?}",
        response.rows[0]
    );
}

// legacy: TestJobsQueryRejectsMalformedNotWhereWithoutLeakingQueryText
#[test]
fn jobs_query_rejects_malformed_not_where_without_leaking_query_text() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let err = run_query(
        &server,
        "SELECT id FROM `local-project.analytics.people` WHERE NOT secret_value",
    )
    .expect_err("malformed NOT WHERE must fail");
    assert!(
        !err.contains("secret_value") && !err.contains("local-project.analytics.people"),
        "query error leaked query text: {err}"
    );
}

// legacy: TestJobsQueryRejectsMalformedOrWhereWithoutLeakingQueryText
#[test]
fn jobs_query_rejects_malformed_or_where_without_leaking_query_text() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let err = run_query(
        &server,
        "SELECT id FROM `local-project.analytics.people` WHERE name = 'secret-value' OR",
    )
    .expect_err("malformed OR WHERE must fail");
    assert!(
        !err.contains("secret-value") && !err.contains("local-project.analytics.people"),
        "query error leaked query text: {err}"
    );
}

// legacy: TestJobsQuerySupportsCountAggregate
#[test]
fn jobs_query_supports_count_aggregate() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    let response = run_query(
        &server,
        "SELECT COUNT(*) AS total FROM `local-project.analytics.people` WHERE active = true",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "1" && response.rows.len() == 1,
        "response rows = {response:?}"
    );
    assert!(
        response.schema.fields.len() == 1
            && response.schema.fields[0].name == "total"
            && response.schema.fields[0].field_type == "INTEGER",
        "schema = {:?}",
        response.schema
    );
    assert!(
        response.rows[0].f[0].v == json!("2"),
        "count value = {:?}",
        response.rows[0].f[0].v
    );
}

// legacy: TestJobsQuerySupportsCountFieldAggregate
#[test]
fn jobs_query_supports_count_field_aggregate() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");
    // legacy inserts {"id":"3","name":"No Age","active":true} via insertAll.
    server
        .append_rows(
            "local-project",
            "analytics",
            "people",
            &[stored_row(
                "row-3",
                &[("id", "\"3\""), ("name", "\"No Age\""), ("active", "true")],
            )],
        )
        .expect("insert row-3");

    let response = run_query(
        &server,
        "SELECT COUNT(age) FROM `local-project.analytics.people`",
    )
    .expect("query")
    .response;
    assert!(
        response.schema.fields.len() == 1 && response.schema.fields[0].name == "f0_",
        "schema = {:?}",
        response.schema
    );
    assert!(
        response.rows.len() == 1 && response.rows[0].f[0].v == json!("2"),
        "count field response = {response:?}"
    );
}

// legacy: TestJobsQuerySupportsNumericAggregates
#[test]
fn jobs_query_supports_numeric_aggregates() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");

    // (name, selector, field_name, field_type, value). The legacy test decodes the
    // HTTP body, so its "68"/float64(31) expectations are the decoded forms of
    // the JSON string/number cells asserted here.
    let tests: [(&str, &str, &str, &str, serde_json::Value); 4] = [
        (
            "sum",
            "SUM(age) AS total_age",
            "total_age",
            "INTEGER",
            json!("68"),
        ),
        (
            "avg",
            "AVG(age) AS average_age",
            "average_age",
            "FLOAT",
            json!("34"),
        ),
        (
            "min",
            "MIN(age) AS youngest",
            "youngest",
            "INTEGER",
            json!(31),
        ),
        ("max", "MAX(age) AS oldest", "oldest", "INTEGER", json!(37)),
    ];
    for (name, selector, field_name, field_type, value) in tests {
        let response = run_query(
            &server,
            &format!("SELECT {selector} FROM `local-project.analytics.people`"),
        )
        .unwrap_or_else(|err| panic!("{name}: query error = {err}"))
        .response;
        assert!(
            response.schema.fields.len() == 1
                && response.schema.fields[0].name == field_name
                && response.schema.fields[0].field_type == field_type,
            "{name}: schema = {:?}",
            response.schema
        );
        assert!(
            response.rows.len() == 1 && response.rows[0].f[0].v == value,
            "{name}: aggregate response = {response:?}"
        );
    }
}

// legacy: TestJobsQuerySupportsGroupedCountAggregate
#[test]
fn jobs_query_supports_grouped_count_aggregate() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");
    // legacy inserts {"id":"3","name":"Margaret","age":29,"active":false}.
    server
        .append_rows(
            "local-project",
            "analytics",
            "people",
            &[stored_row(
                "row-3",
                &[
                    ("id", "\"3\""),
                    ("name", "\"Margaret\""),
                    ("age", "29"),
                    ("active", "false"),
                ],
            )],
        )
        .expect("insert row-3");

    let response = run_query(
        &server,
        "SELECT active, COUNT(*) AS total FROM `local-project.analytics.people` GROUP BY active ORDER BY active",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "2" && response.rows.len() == 2,
        "response rows = {response:?}"
    );
    assert!(
        response.schema.fields.len() == 2
            && response.schema.fields[0].name == "active"
            && response.schema.fields[1].name == "total",
        "schema = {:?}",
        response.schema
    );
    assert!(
        response.rows[0].f[0].v == json!("false") && response.rows[0].f[1].v == json!("1"),
        "false group = {:?}",
        response.rows[0]
    );
    assert!(
        response.rows[1].f[0].v == json!("true") && response.rows[1].f[1].v == json!("2"),
        "true group = {:?}",
        response.rows[1]
    );
}

// legacy: TestJobsQuerySupportsGroupedOrderByDesc
#[test]
fn jobs_query_supports_grouped_order_by_desc() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");
    insert_rows_for_test(&server, "local-project", "analytics", "people");
    server
        .append_rows(
            "local-project",
            "analytics",
            "people",
            &[stored_row(
                "row-3",
                &[
                    ("id", "\"3\""),
                    ("name", "\"Margaret\""),
                    ("age", "29"),
                    ("active", "false"),
                ],
            )],
        )
        .expect("insert row-3");

    let response = run_query(
        &server,
        "SELECT active, COUNT(*) AS total FROM `local-project.analytics.people` GROUP BY active ORDER BY active DESC",
    )
    .expect("query")
    .response;
    assert!(
        response.total_rows == "2" && response.rows.len() == 2,
        "response rows = {response:?}"
    );
    assert!(
        response.rows[0].f[0].v == json!("true") && response.rows[0].f[1].v == json!("2"),
        "true group first = {:?}",
        response.rows[0]
    );
    assert!(
        response.rows[1].f[0].v == json!("false") && response.rows[1].f[1].v == json!("1"),
        "false group second = {:?}",
        response.rows[1]
    );
}

// legacy: TestJobsQueryRejectsGroupByFieldMismatch
#[test]
fn jobs_query_rejects_group_by_field_mismatch() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_dataset_for_test(&server, "local-project", "analytics");
    create_table_for_test(&server, "local-project", "analytics", "people");

    let err = run_query(
        &server,
        "SELECT active, COUNT(*) AS total FROM `local-project.analytics.people` GROUP BY name",
    )
    .expect_err("GROUP BY field mismatch must fail");
    assert_eq!(err, "GROUP BY field must be selected");
}

// --- multi-aggregate SELECT lists (devcloud extension beyond the legacy port) --

const ACCESS_LOG_VALIDATION_QUERY: &str = "SELECT COUNT(*) AS c, COUNT(DISTINCT registration_id) AS d, COUNTIF(access_time IS NULL) AS n, MIN(access_time) AS mi, MAX(access_time) AS ma, MIN(load_date) AS ld, MAX(load_date) AS lx FROM `local-project.analytics.access_log`";

fn create_access_log_table(server: &Server) {
    create_dataset_for_test(server, "local-project", "analytics");
    let body = json!({
        "tableReference": {"tableId": "access_log"},
        "schema": {"fields": [
            {"name": "registration_id", "type": "STRING"},
            {"name": "access_time", "type": "TIMESTAMP"},
            {"name": "load_date", "type": "DATE"},
            {"name": "amount", "type": "INTEGER"}
        ]}
    });
    let response = server.create_table("local-project", "analytics", body.to_string().as_bytes());
    assert_eq!(
        response.status,
        200,
        "create table: {}",
        response.body_str()
    );
}

/// Duplicate ids, NULL ids/timestamps/amounts (explicit `null` and missing keys).
fn insert_access_log_rows(server: &Server) {
    let body = json!({"rows": [
        {"insertId": "a1", "json": {"registration_id": "r1", "access_time": "2026-12-01T09:00:00Z", "load_date": "2026-12-01", "amount": 10}},
        {"insertId": "a2", "json": {"registration_id": "r1", "access_time": "2026-12-01T07:30:00Z", "load_date": "2026-12-01", "amount": 5}},
        {"insertId": "a3", "json": {"registration_id": "r2", "access_time": null, "load_date": "2026-12-01", "amount": null}},
        {"insertId": "a4", "json": {"registration_id": "r3", "access_time": "2026-11-30T23:59:59Z", "load_date": "2026-11-30", "amount": 7}},
        {"insertId": "a5", "json": {"registration_id": null, "access_time": "2026-12-01T12:00:00Z", "load_date": "2026-12-02"}}
    ]});
    let response = server.insert_rows(
        "local-project",
        "analytics",
        "access_log",
        body.to_string().as_bytes(),
    );
    assert_eq!(response.status, 200, "insert rows: {}", response.body_str());
    assert!(
        !response.body_str().contains("insertErrors"),
        "insert errors: {}",
        response.body_str()
    );
}

/// `jobs.query` the way google-cloud-bigquery (Python) sends it:
/// `formatOptions.useInt64Timestamp = true`.
fn jobs_query_response(server: &Server, query: &str) -> QueryResponse {
    jobs_query_response_with(server, query, true)
}

fn jobs_query_response_with(
    server: &Server,
    query: &str,
    use_int64_timestamp: bool,
) -> QueryResponse {
    let body = json!({
        "query": query,
        "useLegacySql": false,
        "formatOptions": {"useInt64Timestamp": use_int64_timestamp}
    });
    let response = server.query_rows("local-project", body.to_string().as_bytes());
    assert_eq!(response.status, 200, "jobs.query: {}", response.body_str());
    serde_json::from_slice(&response.body).expect("decode jobs.query response")
}

/// `jobs.insert` (query job) followed by `getQueryResults` with
/// `formatOptions.useInt64Timestamp=true`, like the Python client.
fn jobs_insert_results(server: &Server, query: &str) -> QueryResponse {
    jobs_insert_results_with(server, query, true)
}

fn jobs_insert_results_with(
    server: &Server,
    query: &str,
    use_int64_timestamp: bool,
) -> QueryResponse {
    let body = json!({"configuration": {"query": {"query": query, "useLegacySql": false}}});
    let inserted = server.insert_job("local-project", body.to_string().as_bytes());
    assert_eq!(inserted.status, 200, "jobs.insert: {}", inserted.body_str());
    let job: JobResource = serde_json::from_slice(&inserted.body).expect("decode job");
    let results = server.get_query_results(
        "local-project",
        &job.job_reference.job_id,
        &Query::parse(&format!(
            "formatOptions.useInt64Timestamp={use_int64_timestamp}"
        )),
    );
    assert_eq!(
        results.status,
        200,
        "getQueryResults: {}",
        results.body_str()
    );
    serde_json::from_slice(&results.body).expect("decode getQueryResults response")
}

/// Asserts the single result row as `(name, type, value)` per column.
fn assert_single_row(
    label: &str,
    response: &QueryResponse,
    expected: &[(&str, &str, serde_json::Value)],
) {
    let schema: Vec<(&str, &str)> = response
        .schema
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.field_type.as_str()))
        .collect();
    let expected_schema: Vec<(&str, &str)> = expected.iter().map(|(n, t, _)| (*n, *t)).collect();
    assert_eq!(schema, expected_schema, "{label}: schema");
    assert_eq!(response.total_rows, "1", "{label}: totalRows");
    assert_eq!(
        response.rows.len(),
        1,
        "{label}: rows = {:?}",
        response.rows
    );
    let values: Vec<&serde_json::Value> = response.rows[0].f.iter().map(|c| &c.v).collect();
    let expected_values: Vec<&serde_json::Value> = expected.iter().map(|(_, _, v)| v).collect();
    assert_eq!(values, expected_values, "{label}: values");
}

#[test]
fn jobs_query_and_insert_support_multiple_aggregates() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);
    insert_access_log_rows(&server);

    let expected = [
        ("c", "INTEGER", json!("5")),
        ("d", "INTEGER", json!("3")),
        ("n", "INTEGER", json!("1")),
        ("mi", "TIMESTAMP", json!("1796083199000000")),
        ("ma", "TIMESTAMP", json!("1796126400000000")),
        ("ld", "DATE", json!("2026-11-30")),
        ("lx", "DATE", json!("2026-12-02")),
    ];
    let query = jobs_query_response(&server, ACCESS_LOG_VALIDATION_QUERY);
    assert_single_row("jobs.query", &query, &expected);
    let inserted = jobs_insert_results(&server, ACCESS_LOG_VALIDATION_QUERY);
    assert_single_row("jobs.insert", &inserted, &expected);

    // TIMESTAMP aggregates use the same wire format as selecting the column.
    let selected = jobs_query_response(
        &server,
        "SELECT access_time FROM `local-project.analytics.access_log` WHERE registration_id = 'r3'",
    );
    assert_eq!(selected.rows[0].f[0].v, json!("1796083199000000"));
}

#[test]
fn jobs_query_and_insert_support_multiple_aggregates_with_typed_where() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);
    insert_access_log_rows(&server);

    let query = format!("{ACCESS_LOG_VALIDATION_QUERY} WHERE load_date = DATE '2026-12-01'");
    let expected = [
        ("c", "INTEGER", json!("3")),
        ("d", "INTEGER", json!("2")),
        ("n", "INTEGER", json!("1")),
        ("mi", "TIMESTAMP", json!("1796110200000000")),
        ("ma", "TIMESTAMP", json!("1796115600000000")),
        ("ld", "DATE", json!("2026-12-01")),
        ("lx", "DATE", json!("2026-12-01")),
    ];
    assert_single_row(
        "jobs.query",
        &jobs_query_response(&server, &query),
        &expected,
    );
    assert_single_row(
        "jobs.insert",
        &jobs_insert_results(&server, &query),
        &expected,
    );
}

#[test]
fn jobs_query_and_insert_multiple_aggregates_over_empty_input() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);

    let expected = [
        ("c", "INTEGER", json!("0")),
        ("d", "INTEGER", json!("0")),
        ("n", "INTEGER", json!("0")),
        ("mi", "TIMESTAMP", json!(null)),
        ("ma", "TIMESTAMP", json!(null)),
        ("ld", "DATE", json!(null)),
        ("lx", "DATE", json!(null)),
    ];
    let query = jobs_query_response(&server, ACCESS_LOG_VALIDATION_QUERY);
    assert_single_row("jobs.query empty table", &query, &expected);
    let inserted = jobs_insert_results(&server, ACCESS_LOG_VALIDATION_QUERY);
    assert_single_row("jobs.insert empty table", &inserted, &expected);

    insert_access_log_rows(&server);
    let no_match = format!("{ACCESS_LOG_VALIDATION_QUERY} WHERE load_date = DATE '2000-01-01'");
    assert_single_row(
        "jobs.query no matching rows",
        &jobs_query_response(&server, &no_match),
        &expected,
    );
}

#[test]
fn jobs_query_countif_treats_null_predicates_as_not_true_and_names_unaliased_columns() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);
    insert_access_log_rows(&server);

    let response = jobs_query_response(
        &server,
        "SELECT COUNTIF(amount > 6), COUNTIF(registration_id = 'r1') AS r1, SUM(amount), AVG(amount), MAX(amount) AS top, COUNT(amount), COUNT(DISTINCT load_date) FROM `local-project.analytics.access_log`",
    );
    assert_single_row(
        "countif",
        &response,
        &[
            ("f0_", "INTEGER", json!("2")),
            ("r1", "INTEGER", json!("2")),
            ("f1_", "INTEGER", json!("22")),
            ("f2_", "FLOAT", json!("7.333333333333333")),
            ("top", "INTEGER", json!(10)),
            ("f3_", "INTEGER", json!("3")),
            ("f4_", "INTEGER", json!("3")),
        ],
    );
}

#[test]
fn jobs_query_supports_multiple_aggregates_with_group_by() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);
    insert_access_log_rows(&server);

    let response = jobs_query_response(
        &server,
        "SELECT COUNT(*) AS c, load_date, COUNT(DISTINCT registration_id) AS d, MAX(access_time) AS ma FROM `local-project.analytics.access_log` GROUP BY load_date ORDER BY load_date",
    );
    let schema: Vec<(&str, &str)> = response
        .schema
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.field_type.as_str()))
        .collect();
    assert_eq!(
        schema,
        [
            ("c", "INTEGER"),
            ("load_date", "DATE"),
            ("d", "INTEGER"),
            ("ma", "TIMESTAMP")
        ]
    );
    let rows: Vec<Vec<serde_json::Value>> = response
        .rows
        .iter()
        .map(|row| row.f.iter().map(|c| c.v.clone()).collect())
        .collect();
    assert_eq!(
        rows,
        [
            vec![
                json!("1"),
                json!("2026-11-30"),
                json!("1"),
                json!("1796083199000000")
            ],
            vec![
                json!("3"),
                json!("2026-12-01"),
                json!("2"),
                json!("1796115600000000")
            ],
            vec![
                json!("1"),
                json!("2026-12-02"),
                json!("0"),
                json!("1796126400000000")
            ],
        ]
    );
}

#[test]
fn jobs_query_rejects_ungrouped_field_next_to_aggregates() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_access_log_table(&server);

    let err = run_query(
        &server,
        "SELECT load_date, COUNT(*) FROM `local-project.analytics.access_log`",
    )
    .expect_err("ungrouped field must fail");
    assert_eq!(err, "selected field must be grouped or aggregated");
}

// --- TIMESTAMP wire encoding and instant/date ordering ------------------------

const T0: &str = "1788393600000000"; // 2026-09-03T00:00:00Z
const T1: &str = "1788397200000000"; // 2026-09-03T01:00:00Z
const T2: &str = "1788400800000000"; // 2026-09-03T02:00:00Z

/// The same instants spelled every way loaders and insertAll accept, plus a
/// RECORD and a REPEATED TIMESTAMP, and unpadded / padded DATEs.
fn create_mixed_timestamp_table(server: &Server) {
    create_dataset_for_test(server, "local-project", "analytics");
    let table = json!({
        "tableReference": {"tableId": "events"},
        "schema": {"fields": [
            {"name": "id", "type": "STRING"},
            {"name": "ts", "type": "TIMESTAMP"},
            {"name": "day", "type": "DATE"},
            {"name": "meta", "type": "RECORD", "fields": [{"name": "seen", "type": "TIMESTAMP"}]},
            {"name": "history", "type": "TIMESTAMP", "mode": "REPEATED"}
        ]}
    });
    let response = server.create_table("local-project", "analytics", table.to_string().as_bytes());
    assert_eq!(
        response.status,
        200,
        "create table: {}",
        response.body_str()
    );
    let rows = json!({"rows": [
        {"json": {"id": "z", "ts": "2026-09-03T01:00:00Z", "day": "2026-10-01",
                  "meta": {"seen": "2026-09-03 01:00:00 UTC"},
                  "history": ["2026-09-03T10:00:00+09:00", "1788400800"]}},
        {"json": {"id": "half", "ts": "2026-09-03 01:00:00.5 UTC", "day": "2026-9-30"}},
        {"json": {"id": "tokyo", "ts": "2026-09-03T10:00:00+09:00", "day": "2026-09-02"}},
        {"json": {"id": "west", "ts": "2026-09-02 23:00:00-03:00", "day": "2026-10-02"}},
        {"json": {"id": "epoch", "ts": "1788393600", "day": null}}
    ]});
    let response = server.insert_rows(
        "local-project",
        "analytics",
        "events",
        rows.to_string().as_bytes(),
    );
    assert_eq!(response.status, 200, "insert rows: {}", response.body_str());
    assert!(
        !response.body_str().contains("insertErrors"),
        "insert errors: {}",
        response.body_str()
    );
}

fn column_values(response: &QueryResponse, column: usize) -> Vec<serde_json::Value> {
    response
        .rows
        .iter()
        .map(|row| row.f[column].v.clone())
        .collect()
}

#[test]
fn timestamp_min_max_use_instants_and_int64_or_float_seconds_on_both_query_paths() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_mixed_timestamp_table(&server);
    let query = "SELECT MIN(ts) AS mi, MAX(ts) AS ma, COUNT(DISTINCT ts) AS d FROM `local-project.analytics.events`";

    let int64 = [
        ("mi", "TIMESTAMP", json!(T0)),
        ("ma", "TIMESTAMP", json!(T2)),
        ("d", "INTEGER", json!("4")),
    ];
    assert_single_row(
        "jobs.query int64",
        &jobs_query_response_with(&server, query, true),
        &int64,
    );
    assert_single_row(
        "jobs.insert int64",
        &jobs_insert_results_with(&server, query, true),
        &int64,
    );

    let float_seconds = [
        ("mi", "TIMESTAMP", json!("1.7883936E9")),
        ("ma", "TIMESTAMP", json!("1.7884008E9")),
        ("d", "INTEGER", json!("4")),
    ];
    assert_single_row(
        "jobs.query float",
        &jobs_query_response_with(&server, query, false),
        &float_seconds,
    );
    assert_single_row(
        "jobs.insert float",
        &jobs_insert_results_with(&server, query, false),
        &float_seconds,
    );
}

#[test]
fn timestamp_where_and_order_by_compare_instants() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_mixed_timestamp_table(&server);
    let table = "`local-project.analytics.events`";

    // (query, expected ids in result order)
    let cases: [(String, &[&str]); 6] = [
        (
            format!("SELECT id FROM {table} WHERE ts = TIMESTAMP '2026-09-03 10:00:00+09:00'"),
            &["z", "tokyo"],
        ),
        (
            format!("SELECT id FROM {table} WHERE ts > TIMESTAMP '2026-09-03T01:00:00Z'"),
            &["half", "west"],
        ),
        // String literal on the simple WHERE path is compared as an instant.
        (
            format!("SELECT id FROM {table} WHERE ts >= '2026-09-03 01:00:00 UTC'"),
            &["z", "half", "tokyo", "west"],
        ),
        // ... and on the expression WHERE path.
        (
            format!("SELECT id FROM {table} WHERE (ts < '2026-09-03T01:00:00.000001Z')"),
            &["z", "tokyo", "epoch"],
        ),
        (
            format!("SELECT id FROM {table} ORDER BY ts"),
            &["epoch", "z", "tokyo", "half", "west"],
        ),
        // DATE values order as dates, not strings ("2026-9-30" < "2026-10-01").
        (
            format!("SELECT id FROM {table} WHERE day < DATE '2026-10-02' ORDER BY day DESC"),
            &["z", "half", "tokyo"],
        ),
    ];
    for (query, expected) in cases {
        let response = jobs_query_response(&server, &query);
        let ids: Vec<serde_json::Value> = column_values(&response, 0);
        let expected: Vec<serde_json::Value> = expected.iter().map(|id| json!(id)).collect();
        assert_eq!(ids, expected, "{query}");
    }

    let response = jobs_query_response(
        &server,
        &format!("SELECT ts, COUNT(*) AS c FROM {table} GROUP BY ts ORDER BY ts"),
    );
    assert_eq!(column_values(&response, 0)[1], json!(T1), "grouped instant");
    assert_eq!(
        column_values(&response, 1)[1],
        json!("2"),
        "z and tokyo group"
    );
}

#[test]
fn tabledata_list_and_queries_encode_nested_timestamps() {
    let dir = tempdir();
    let server = new_server(&dir);
    create_mixed_timestamp_table(&server);

    let list = |params: &str| -> serde_json::Value {
        let response = server.list_rows(
            "local-project",
            "analytics",
            "events",
            &Query::parse(params),
        );
        assert_eq!(
            response.status,
            200,
            "tabledata.list: {}",
            response.body_str()
        );
        let body: serde_json::Value =
            serde_json::from_slice(&response.body).expect("decode tabledata.list");
        body["rows"][0]["f"].clone()
    };

    let int64 = list("formatOptions.useInt64Timestamp=true");
    assert_eq!(int64[1]["v"], json!(T1), "top-level");
    assert_eq!(int64[3]["v"], json!({"seen": T1}), "RECORD sub-field");
    assert_eq!(int64[4]["v"], json!([T1, T2]), "REPEATED");
    assert_eq!(int64[2]["v"], json!("2026-10-01"), "DATE untouched");

    for params in ["", "formatOptions.useInt64Timestamp=false"] {
        let float_seconds = list(params);
        assert_eq!(float_seconds[1]["v"], json!("1.7883972E9"), "{params:?}");
        assert_eq!(
            float_seconds[3]["v"],
            json!({"seen": "1.7883972E9"}),
            "{params:?}"
        );
        assert_eq!(
            float_seconds[4]["v"],
            json!(["1.7883972E9", "1.7884008E9"]),
            "{params:?}"
        );
    }

    let query = "SELECT meta, history FROM `local-project.analytics.events` WHERE id = 'z'";
    let response = jobs_query_response(&server, query);
    assert_eq!(response.rows[0].f[0].v, json!({"seen": T1}));
    assert_eq!(response.rows[0].f[1].v, json!([T1, T2]));
    let response = jobs_insert_results_with(&server, query, false);
    assert_eq!(
        response.rows[0].f[1].v,
        json!(["1.7883972E9", "1.7884008E9"])
    );
}

// --- minimal tempdir --------------------------------------------------------

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut dir = std::env::temp_dir();
    dir.push(format!("devcloud-bq-sql-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}
