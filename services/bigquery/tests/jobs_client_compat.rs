//! Compatibility with google-cloud-bigquery (Python 3.x): an explicit
//! `maxResults=0` returns no rows, and a job resource carries only the
//! configuration sub-object of its own type.

use devcloud_bigquery::model::QueryResponse;
use devcloud_bigquery::server::{Config, Server};
use devcloud_bigquery::validation::Query;
use devcloud_s3::store::FileBucketStore;
use serde_json::{json, Value};

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut dir = std::env::temp_dir();
    dir.push(format!("devcloud-bq-cc-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

fn new_server() -> Server {
    let store_dir = tempdir();
    let store = FileBucketStore::new(store_dir.to_string_lossy().into_owned());
    store.create_bucket("bq-exports").expect("bucket");
    Server::new(Config {
        project: "local-project".to_string(),
        location: "US".to_string(),
        storage_path: tempdir().to_string_lossy().into_owned(),
        ..Default::default()
    })
    .with_object_store(store)
}

fn seed(server: &Server) {
    let r = server.create_dataset(
        "local-project",
        br#"{"datasetReference":{"datasetId":"analytics"}}"#,
    );
    assert_eq!(r.status, 200, "{}", r.body_str());
    let r = server.create_table(
        "local-project",
        "analytics",
        br#"{"tableReference":{"tableId":"people"},"schema":{"fields":[{"name":"id","type":"STRING"},{"name":"seen","type":"TIMESTAMP"}]}}"#,
    );
    assert_eq!(r.status, 200, "{}", r.body_str());
    let r = server.insert_rows(
        "local-project",
        "analytics",
        "people",
        br#"{"rows":[{"insertId":"1","json":{"id":"1","seen":"2026-01-01T00:00:00Z"}},{"insertId":"2","json":{"id":"2","seen":"2026-01-02T00:00:00Z"}}]}"#,
    );
    assert_eq!(r.status, 200, "{}", r.body_str());
}

const SELECT: &str = "SELECT id, seen FROM `local-project.analytics.people` ORDER BY id";

#[test]
fn get_query_results_max_results_zero_returns_no_rows_but_total_rows() {
    let server = new_server();
    seed(&server);
    let body = json!({"query": SELECT, "useLegacySql": false, "jobReference": {"jobId": "q1"}});
    let insert = server.insert_job(
        "local-project",
        json!({"jobReference": {"jobId": "q1"}, "configuration": {"query": {"query": SELECT, "useLegacySql": false}}})
            .to_string()
            .as_bytes(),
    );
    assert_eq!(insert.status, 200, "{}", insert.body_str());
    let _ = body;

    let zero = server.get_query_results(
        "local-project",
        "q1",
        &Query::parse("maxResults=0&location=US"),
    );
    assert_eq!(zero.status, 200);
    let resp: Value = serde_json::from_slice(&zero.body).unwrap();
    assert!(resp.get("rows").is_none(), "{resp}");
    assert_eq!(resp["totalRows"], "2");
    assert_eq!(resp["jobComplete"], true);
    assert_eq!(resp["jobReference"]["jobId"], "q1");
    assert!(resp["schema"]["fields"].is_array());
    assert_eq!(resp["pageToken"], "0");

    // Absent maxResults keeps the default page.
    let default = server.get_query_results("local-project", "q1", &Query::parse("location=US"));
    let resp: QueryResponse = serde_json::from_slice(&default.body).unwrap();
    assert_eq!(resp.rows.len(), 2);
}

#[test]
fn jobs_query_max_results_zero_returns_no_rows() {
    let server = new_server();
    seed(&server);
    let zero = server.query_rows(
        "local-project",
        json!({"query": SELECT, "useLegacySql": false, "maxResults": 0})
            .to_string()
            .as_bytes(),
    );
    assert_eq!(zero.status, 200, "{}", zero.body_str());
    let resp: Value = serde_json::from_slice(&zero.body).unwrap();
    assert!(resp.get("rows").is_none(), "{resp}");
    assert_eq!(resp["totalRows"], "2");
    assert_eq!(resp["jobComplete"], true);

    let absent = server.query_rows(
        "local-project",
        json!({"query": SELECT, "useLegacySql": false})
            .to_string()
            .as_bytes(),
    );
    let resp: Value = serde_json::from_slice(&absent.body).unwrap();
    assert_eq!(resp["rows"].as_array().unwrap().len(), 2);
}

#[test]
fn tabledata_list_max_results_zero_returns_no_rows() {
    let server = new_server();
    seed(&server);
    let zero = server.list_rows(
        "local-project",
        "analytics",
        "people",
        &Query::parse("maxResults=0"),
    );
    assert_eq!(zero.status, 200, "{}", zero.body_str());
    let resp: Value = serde_json::from_slice(&zero.body).unwrap();
    assert!(resp.get("rows").is_none(), "{resp}");
    assert_eq!(resp["totalRows"], "2");

    let absent = server.list_rows("local-project", "analytics", "people", &Query::parse(""));
    let resp: Value = serde_json::from_slice(&absent.body).unwrap();
    assert_eq!(resp["rows"].as_array().unwrap().len(), 2);
}

fn assert_only_config_key(server: &Server, job_id: &str, body: Value, key: &str) {
    let insert = server.insert_job("local-project", body.to_string().as_bytes());
    assert_eq!(insert.status, 200, "{}", insert.body_str());
    let inserted: Value = serde_json::from_slice(&insert.body).unwrap();
    let got = server.get_job("local-project", job_id);
    assert_eq!(got.status, 200, "{}", got.body_str());
    let fetched: Value = serde_json::from_slice(&got.body).unwrap();
    for resource in [&inserted, &fetched] {
        let keys: Vec<&String> = resource["configuration"]
            .as_object()
            .unwrap()
            .keys()
            .collect();
        assert_eq!(keys, vec![key], "{job_id}: {resource}");
    }
}

#[test]
fn job_resources_carry_only_their_own_configuration_key() {
    let server = new_server();
    seed(&server);
    assert_only_config_key(
        &server,
        "load1",
        json!({"jobReference":{"jobId":"load1"},"configuration":{"load":{
            "destinationTable":{"datasetId":"analytics","tableId":"people_load"},
            "sourceUris":["gs://bq-exports/none.ndjson"],"sourceFormat":"NEWLINE_DELIMITED_JSON"}}}),
        "load",
    );
    assert_only_config_key(
        &server,
        "copy1",
        json!({"jobReference":{"jobId":"copy1"},"configuration":{"copy":{
            "sourceTable":{"datasetId":"analytics","tableId":"people"},
            "destinationTable":{"datasetId":"analytics","tableId":"people_copy"}}}}),
        "copy",
    );
    assert_only_config_key(
        &server,
        "extract1",
        json!({"jobReference":{"jobId":"extract1"},"configuration":{"extract":{
            "sourceTable":{"datasetId":"analytics","tableId":"people"},
            "destinationUris":["gs://bq-exports/people.ndjson"],
            "destinationFormat":"NEWLINE_DELIMITED_JSON"}}}),
        "extract",
    );
    assert_only_config_key(
        &server,
        "query1",
        json!({"jobReference":{"jobId":"query1"},"configuration":{"query":{"query":SELECT,"useLegacySql":false}}}),
        "query",
    );
}

#[test]
fn dry_run_query_job_keeps_dry_run_next_to_query() {
    let server = new_server();
    seed(&server);
    let insert = server.insert_job(
        "local-project",
        json!({"jobReference":{"jobId":"dry1"},"configuration":{"dryRun":true,"query":{"query":SELECT,"useLegacySql":false}}})
            .to_string()
            .as_bytes(),
    );
    let resource: Value = serde_json::from_slice(&insert.body).unwrap();
    let mut keys: Vec<&String> = resource["configuration"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    keys.sort();
    assert_eq!(keys, vec!["dryRun", "query"], "{resource}");
}

#[test]
fn select_items_accept_alias_without_as() {
    let server = new_server();
    seed(&server);
    let resp = server.query_rows(
        "local-project",
        json!({"query": "SELECT COUNT(*) c, COUNT(DISTINCT id) d, COUNTIF(seen IS NULL) n, MIN(seen) mi FROM `local-project.analytics.people`", "useLegacySql": false})
            .to_string()
            .as_bytes(),
    );
    assert_eq!(resp.status, 200, "{}", resp.body_str());
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    let names: Vec<&str> = body["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["c", "d", "n", "mi"]);
    assert_eq!(body["rows"][0]["f"][0]["v"], "2");
}
