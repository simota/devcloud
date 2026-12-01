//! `jobs.insert` load jobs with `sourceFormat: PARQUET` over the shared S3
//! `FileBucketStore`. Parquet fixtures are written in-test with the `parquet`
//! crate: one in the shape devcloud's Redshift `UNLOAD ... FORMAT PARQUET`
//! writes, one in the shape pyarrow writes (snappy, dictionary encoding,
//! several row groups and pages, legacy INT96 timestamps).

use std::sync::Arc;

use devcloud_bigquery::model::{JobResource, TableDataListResponse, TableResource};
use devcloud_bigquery::routes::{self, Request};
use devcloud_bigquery::server::{Config, Server};
use devcloud_bigquery::validation::Query;
use devcloud_s3::objops::PutObjectInput;
use devcloud_s3::store::FileBucketStore;
use parquet::basic::{Compression, Encoding};
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, Int32Type, Int64Type, Int96, Int96Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
use parquet::schema::parser::parse_message_type;
use serde_json::{json, Value};

const BUCKET: &str = "bq-parquet";

/// 2024-01-02T03:04:05.123456Z
const TS_2024_MICROS: i64 = 1_704_164_645_123_456;
/// 2024-01-02
const DATE_2024_DAYS: i32 = 19_724;

const STAGING_SCHEMA: &str = r#"{"fields":[{"name":"Event_TS","type":"TIMESTAMP","mode":"REQUIRED"},{"name":"event_date","type":"DATE","mode":"REQUIRED"},{"name":"name","type":"STRING","mode":"NULLABLE"},{"name":"qty","type":"INTEGER","mode":"NULLABLE"},{"name":"note","type":"STRING","mode":"NULLABLE"}]}"#;

enum Column {
    Int32(Vec<i32>, Option<Vec<i16>>),
    Int64(Vec<i64>, Option<Vec<i16>>),
    Int96(Vec<Int96>, Option<Vec<i16>>),
    Double(Vec<f64>, Option<Vec<i16>>),
    Bool(Vec<bool>, Option<Vec<i16>>),
    Bytes(Vec<ByteArray>, Option<Vec<i16>>),
}

fn write_column(mut writer: SerializedColumnWriter<'_>, column: &Column) {
    match column {
        Column::Int32(values, defs) => {
            writer
                .typed::<Int32Type>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
        Column::Int64(values, defs) => {
            writer
                .typed::<Int64Type>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
        Column::Int96(values, defs) => {
            writer
                .typed::<Int96Type>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
        Column::Double(values, defs) => {
            writer
                .typed::<DoubleType>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
        Column::Bool(values, defs) => {
            writer
                .typed::<BoolType>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
        Column::Bytes(values, defs) => {
            writer
                .typed::<ByteArrayType>()
                .write_batch(values, defs.as_deref(), None)
                .unwrap();
        }
    }
    writer.close().unwrap();
}

/// Writes one row group per entry of `row_groups`, each a list of columns in
/// schema order.
fn write_parquet(schema: &str, props: WriterProperties, row_groups: &[Vec<Column>]) -> Vec<u8> {
    let schema = Arc::new(parse_message_type(schema).unwrap());
    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Arc::new(props)).unwrap();
    for columns in row_groups {
        let mut group = writer.next_row_group().unwrap();
        for column in columns {
            let column_writer = group.next_column().unwrap().expect("schema column");
            write_column(column_writer, column);
        }
        assert!(group.next_column().unwrap().is_none());
        group.close().unwrap();
    }
    writer.into_inner().unwrap()
}

fn text(value: &str) -> ByteArray {
    ByteArray::from(value)
}

/// The Redshift UNLOAD shape: every column OPTIONAL, INT64
/// TIMESTAMP(MICROS, isAdjustedToUTC=false), INT32 DATE, BYTE_ARRAY UTF8.
fn redshift_unload_parquet() -> Vec<u8> {
    write_parquet(
        "message unload {
            optional int64 event_ts (TIMESTAMP(MICROS,false));
            optional int32 event_date (DATE);
            optional binary name (UTF8);
            optional int64 qty;
        }",
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
        &[vec![
            Column::Int64(vec![TS_2024_MICROS, 0, -1], Some(vec![1, 1, 1])),
            Column::Int32(vec![DATE_2024_DAYS, 0, -1], Some(vec![1, 1, 1])),
            Column::Bytes(
                vec![text("alpha"), text("<β & \"q\">")],
                Some(vec![1, 1, 0]),
            ),
            Column::Int64(vec![7, 9], Some(vec![1, 0, 1])),
        ]],
    )
}

/// The same rows as [`redshift_unload_parquet`], as NDJSON in BigQuery's
/// TIMESTAMP/DATE text forms.
const REDSHIFT_UNLOAD_NDJSON: &str = concat!(
    r#"{"Event_TS":"2024-01-02 03:04:05.123456 UTC","event_date":"2024-01-02","name":"alpha","qty":7}"#,
    "\n",
    r#"{"Event_TS":"1970-01-01 00:00:00 UTC","event_date":"1970-01-01","name":"<β & \"q\">"}"#,
    "\n",
    r#"{"Event_TS":"1969-12-31 23:59:59.999999 UTC","event_date":"1969-12-31","qty":9}"#,
    "\n",
);

/// The pyarrow shape: snappy, dictionary-encoded strings, two row groups of
/// 50 rows split into 10-row pages, millisecond / nanosecond / INT96
/// timestamps, DECIMAL, BYTES, DOUBLE, BOOLEAN.
fn pyarrow_parquet() -> Vec<u8> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(true)
        .set_data_page_row_count_limit(10)
        .set_write_batch_size(10)
        .build();
    let row_groups: Vec<Vec<Column>> = (0..2)
        .map(|group| {
            let ids: Vec<i64> = (0..50).map(|i| group * 50 + i).collect();
            let city_defs: Vec<i16> = ids.iter().map(|id| i16::from(id % 5 != 4)).collect();
            let cities: Vec<ByteArray> = ids
                .iter()
                .filter(|id| *id % 5 != 4)
                .map(|id| text(["Tokyo", "Osaka", "Nagoya"][(*id % 3) as usize]))
                .collect();
            let ts_ms: Vec<i64> = ids.iter().map(|id| 1_704_164_645_123 + id).collect();
            let ts_ns: Vec<i64> = ids
                .iter()
                .map(|id| TS_2024_MICROS * 1_000 + 789 + id * 1_000)
                .collect();
            let scores: Vec<f64> = ids.iter().map(|id| *id as f64 + 0.25).collect();
            let flags: Vec<bool> = ids.iter().map(|id| id % 2 == 0).collect();
            let amounts: Vec<i32> = ids.iter().map(|id| 12_345 + *id as i32).collect();
            let blobs: Vec<ByteArray> = ids
                .iter()
                .map(|id| ByteArray::from(vec![0u8, 255, *id as u8]))
                .collect();
            let legacy: Vec<Int96> = ids
                .iter()
                .map(|id| {
                    // 2024-01-02 (Julian day 2460312) at 03:04:05.123456789 + id µs.
                    let nanos_of_day: u64 = 11_045_123_456_789 + (*id as u64) * 1_000;
                    let mut value = Int96::new();
                    value.set_data(nanos_of_day as u32, (nanos_of_day >> 32) as u32, 2_460_312);
                    value
                })
                .collect();
            vec![
                Column::Int64(ids, None),
                Column::Bytes(cities, Some(city_defs)),
                Column::Int64(ts_ms, Some(vec![1; 50])),
                Column::Int64(ts_ns, Some(vec![1; 50])),
                Column::Double(scores, Some(vec![1; 50])),
                Column::Bool(flags, Some(vec![1; 50])),
                Column::Int32(amounts, Some(vec![1; 50])),
                Column::Bytes(blobs, Some(vec![1; 50])),
                Column::Int96(legacy, Some(vec![1; 50])),
            ]
        })
        .collect();
    write_parquet(
        "message schema {
            required int64 id;
            optional binary city (STRING);
            optional int64 ts_ms (TIMESTAMP(MILLIS,true));
            optional int64 ts_ns (TIMESTAMP(NANOS,true));
            optional double score;
            optional boolean flag;
            optional int32 amount (DECIMAL(9,2));
            optional binary blob;
            optional int96 legacy_ts;
        }",
        props,
        &row_groups,
    )
}

fn new_server(
    store_dir: &std::path::Path,
    data_dir: &std::path::Path,
) -> (Server, FileBucketStore) {
    let store = FileBucketStore::new(store_dir.to_string_lossy().into_owned());
    store.create_bucket(BUCKET).expect("create bucket");
    let server = Server::new(Config {
        project: "local-project".to_string(),
        location: "US".to_string(),
        storage_path: data_dir.to_string_lossy().into_owned(),
        ..Default::default()
    })
    .with_object_store(FileBucketStore::new(
        store_dir.to_string_lossy().into_owned(),
    ));
    let response = server.create_dataset(
        "local-project",
        br#"{"datasetReference":{"datasetId":"analytics"}}"#,
    );
    assert_eq!(response.status, 200, "{}", response.body_str());
    (server, store)
}

fn put_object(store: &FileBucketStore, key: &str, body: Vec<u8>) {
    store
        .put_object(PutObjectInput {
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            body,
            content_type: "application/octet-stream".to_string(),
            ..Default::default()
        })
        .expect("put object");
}

fn create_table(server: &Server, table_id: &str, schema: &str) {
    let body = format!(r#"{{"tableReference":{{"tableId":"{table_id}"}},"schema":{schema}}}"#);
    let response = server.create_table("local-project", "analytics", body.as_bytes());
    assert_eq!(response.status, 200, "{}", response.body_str());
}

fn insert_load_job(server: &Server, load: Value) -> JobResource {
    let body = json!({"configuration": {"load": load}});
    let response = server.insert_job("local-project", body.to_string().as_bytes());
    assert_eq!(response.status, 200, "{}", response.body_str());
    serde_json::from_slice(&response.body).expect("decode job")
}

fn list_rows(server: &Server, table_id: &str) -> TableDataListResponse {
    let response = server.list_rows(
        "local-project",
        "analytics",
        table_id,
        &Query::parse("maxResults=1000"),
    );
    assert_eq!(response.status, 200, "{}", response.body_str());
    serde_json::from_slice(&response.body).expect("decode rows")
}

fn row_values(rows: &TableDataListResponse) -> Vec<Vec<Value>> {
    rows.rows
        .iter()
        .map(|row| row.f.iter().map(|cell| cell.v.clone()).collect())
        .collect()
}

fn get_table(server: &Server, table_id: &str) -> TableResource {
    let response = server.get_table("local-project", "analytics", table_id);
    assert_eq!(response.status, 200, "{}", response.body_str());
    serde_json::from_slice(&response.body).expect("decode table")
}

fn uri(key: &str) -> String {
    format!("gs://{BUCKET}/{key}")
}

#[test]
fn parquet_load_matches_ndjson_load_for_redshift_unload_files() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(
        &store,
        "unload/part_0000_part_00.parquet",
        redshift_unload_parquet(),
    );
    put_object(
        &store,
        "unload/part_0001_part_00.parquet",
        redshift_unload_parquet(),
    );
    put_object(
        &store,
        "unload/rows.ndjson",
        REDSHIFT_UNLOAD_NDJSON.as_bytes().to_vec(),
    );
    create_table(&server, "staging", STAGING_SCHEMA);
    create_table(&server, "staging_ndjson", STAGING_SCHEMA);

    let job = insert_load_job(
        &server,
        json!({
            "sourceUris": [uri("unload/part_0000_part_00.parquet"), uri("unload/part_0001_part_00.parquet")],
            "destinationTable": {"datasetId": "analytics", "tableId": "staging"},
            "sourceFormat": "PARQUET",
            "schema": serde_json::from_str::<Value>(STAGING_SCHEMA).unwrap(),
            "createDisposition": "CREATE_NEVER",
            "writeDisposition": "WRITE_TRUNCATE",
        }),
    );
    assert_eq!(job.status.state, "DONE");
    assert!(job.status.error_result.is_none(), "job = {job:?}");
    insert_load_job(
        &server,
        json!({
            "sourceUris": [uri("unload/rows.ndjson"), uri("unload/rows.ndjson")],
            "destinationTable": {"datasetId": "analytics", "tableId": "staging_ndjson"},
            "sourceFormat": "NEWLINE_DELIMITED_JSON",
        }),
    );

    let parquet_rows = list_rows(&server, "staging");
    assert_eq!(parquet_rows.total_rows, "6");
    let values = row_values(&parquet_rows);
    assert_eq!(
        values[0],
        vec![
            json!("2024-01-02 03:04:05.123456 UTC"),
            json!("2024-01-02"),
            json!("alpha"),
            json!("7"),
            Value::Null,
        ]
    );
    assert_eq!(
        values[1],
        vec![
            json!("1970-01-01 00:00:00 UTC"),
            json!("1970-01-01"),
            json!("<β & \"q\">"),
            Value::Null,
            Value::Null,
        ]
    );
    assert_eq!(
        values[2],
        vec![
            json!("1969-12-31 23:59:59.999999 UTC"),
            json!("1969-12-31"),
            Value::Null,
            json!("9"),
            Value::Null,
        ]
    );
    assert_eq!(values, row_values(&list_rows(&server, "staging_ndjson")));

    let parquet_table = get_table(&server, "staging");
    let ndjson_table = get_table(&server, "staging_ndjson");
    assert_eq!(parquet_table.num_rows, "6");
    assert_eq!(parquet_table.num_bytes, ndjson_table.num_bytes);

    let query = |table: &str| {
        let body = json!({
            "query": format!("SELECT name, Event_TS FROM analytics.{table} WHERE qty = 7"),
            "useLegacySql": false,
        });
        let response = server.query_rows("local-project", body.to_string().as_bytes());
        assert_eq!(response.status, 200, "{}", response.body_str());
        let result: Value = serde_json::from_slice(&response.body).unwrap();
        result["rows"].clone()
    };
    let parquet_query = query("staging");
    assert_eq!(
        parquet_query,
        json!([
            {"f": [{"v": "alpha"}, {"v": "2024-01-02 03:04:05.123456 UTC"}]},
            {"f": [{"v": "alpha"}, {"v": "2024-01-02 03:04:05.123456 UTC"}]},
        ])
    );
    assert_eq!(parquet_query, query("staging_ndjson"));
}

#[test]
fn parquet_load_reads_snappy_dictionary_multi_row_group_files() {
    let body = pyarrow_parquet();
    let reader = SerializedFileReader::new(prost::bytes::Bytes::from(body.clone())).unwrap();
    assert_eq!(reader.num_row_groups(), 2);
    let city = reader.metadata().row_group(0).column(1);
    assert_eq!(city.compression(), Compression::SNAPPY);
    assert!(
        city.encodings()
            .any(|encoding| encoding == Encoding::RLE_DICTIONARY),
        "city column must be dictionary encoded"
    );
    let pages = reader
        .get_row_group(0)
        .unwrap()
        .get_column_page_reader(0)
        .unwrap()
        .count();
    assert!(pages > 2, "expected several data pages, got {pages}");

    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(&store, "pyarrow/data.parquet", body);
    let schema = json!({"fields": [
        {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
        {"name": "city", "type": "STRING"},
        {"name": "ts_ms", "type": "TIMESTAMP"},
        {"name": "ts_ns", "type": "TIMESTAMP"},
        {"name": "score", "type": "FLOAT"},
        {"name": "flag", "type": "BOOLEAN"},
        {"name": "amount", "type": "NUMERIC"},
        {"name": "blob", "type": "BYTES"},
        {"name": "legacy_ts", "type": "TIMESTAMP"},
        {"name": "missing", "type": "DATE", "mode": "NULLABLE"},
    ]});
    let job = insert_load_job(
        &server,
        json!({
            "sourceUris": [uri("pyarrow/data.parquet")],
            "destinationTable": {"datasetId": "analytics", "tableId": "events"},
            "sourceFormat": "PARQUET",
            "schema": schema,
            "createDisposition": "CREATE_IF_NEEDED",
        }),
    );
    assert!(job.status.error_result.is_none(), "job = {job:?}");

    let rows = list_rows(&server, "events");
    assert_eq!(rows.total_rows, "100");
    let values = row_values(&rows);
    assert_eq!(
        values[0],
        vec![
            json!("0"),
            json!("Tokyo"),
            json!("2024-01-02 03:04:05.123000 UTC"),
            json!("2024-01-02 03:04:05.123456 UTC"),
            json!(0.25),
            json!("true"),
            json!("123.45"),
            json!("AP8A"),
            json!("2024-01-02 03:04:05.123456 UTC"),
            Value::Null,
        ]
    );
    assert_eq!(values[4][1], Value::Null, "every fifth city is NULL");
    assert_eq!(
        values[73],
        vec![
            json!("73"),
            json!("Osaka"),
            json!("2024-01-02 03:04:05.196000 UTC"),
            json!("2024-01-02 03:04:05.123529 UTC"),
            json!(73.25),
            json!("false"),
            json!("124.18"),
            json!("AP9J"),
            json!("2024-01-02 03:04:05.123529 UTC"),
            Value::Null,
        ]
    );
    assert_eq!(get_table(&server, "events").num_rows, "100");
}

#[test]
fn parquet_load_without_schema_infers_it_from_the_file() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(&store, "pyarrow/data.parquet", pyarrow_parquet());
    let job = insert_load_job(
        &server,
        json!({
            "sourceUris": [uri("pyarrow/data.parquet")],
            "destinationTable": {"datasetId": "analytics", "tableId": "inferred"},
            "sourceFormat": "PARQUET",
        }),
    );
    assert!(job.status.error_result.is_none(), "job = {job:?}");
    let table = get_table(&server, "inferred");
    let fields: Vec<(String, String, String)> = table
        .schema
        .fields
        .iter()
        .map(|field| {
            (
                field.name.clone(),
                field.field_type.clone(),
                field.mode.clone(),
            )
        })
        .collect();
    let expected = [
        ("id", "INTEGER", "REQUIRED"),
        ("city", "STRING", "NULLABLE"),
        ("ts_ms", "TIMESTAMP", "NULLABLE"),
        ("ts_ns", "TIMESTAMP", "NULLABLE"),
        ("score", "FLOAT", "NULLABLE"),
        ("flag", "BOOLEAN", "NULLABLE"),
        ("amount", "NUMERIC", "NULLABLE"),
        ("blob", "BYTES", "NULLABLE"),
        ("legacy_ts", "TIMESTAMP", "NULLABLE"),
    ]
    .map(|(name, ty, mode)| (name.to_string(), ty.to_string(), mode.to_string()));
    assert_eq!(fields, expected);
    assert_eq!(table.num_rows, "100");
}

#[test]
fn parquet_load_with_null_in_required_field_fails_and_leaves_table_unchanged() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(&store, "good.parquet", redshift_unload_parquet());
    put_object(
        &store,
        "null-ts.parquet",
        write_parquet(
            "message unload {
                optional int64 event_ts (TIMESTAMP(MICROS,false));
                optional int32 event_date (DATE);
            }",
            WriterProperties::builder().build(),
            &[vec![
                Column::Int64(vec![TS_2024_MICROS], Some(vec![1, 0])),
                Column::Int32(vec![DATE_2024_DAYS, DATE_2024_DAYS], Some(vec![1, 1])),
            ]],
        ),
    );
    create_table(&server, "staging", STAGING_SCHEMA);
    let load = |uris: Vec<String>| {
        insert_load_job(
            &server,
            json!({
                "sourceUris": uris,
                "destinationTable": {"datasetId": "analytics", "tableId": "staging"},
                "sourceFormat": "PARQUET",
                "schema": serde_json::from_str::<Value>(STAGING_SCHEMA).unwrap(),
                "createDisposition": "CREATE_NEVER",
                "writeDisposition": "WRITE_TRUNCATE",
            }),
        )
    };
    let first = load(vec![uri("good.parquet")]);
    assert!(first.status.error_result.is_none(), "job = {first:?}");
    let before = list_rows(&server, "staging");
    assert_eq!(before.total_rows, "3");

    let failed = load(vec![uri("good.parquet"), uri("null-ts.parquet")]);
    assert_eq!(failed.status.state, "DONE");
    let error = failed.status.error_result.clone().expect("errorResult");
    assert_eq!(error.reason, "invalid");
    assert!(
        error.message.contains("\"Event_TS\" is NULL in row 2")
            && error.message.contains("gs://bq-parquet/null-ts.parquet"),
        "errorResult = {error:?}"
    );
    assert_eq!(failed.status.errors, vec![error]);

    let fetched = server.get_job("local-project", &failed.job_reference.job_id);
    let fetched: JobResource = serde_json::from_slice(&fetched.body).unwrap();
    assert!(
        fetched.status.error_result.is_some(),
        "jobs.get = {fetched:?}"
    );

    let after = list_rows(&server, "staging");
    assert_eq!(row_values(&after), row_values(&before));
    assert_eq!(get_table(&server, "staging").num_rows, "3");
}

#[test]
fn parquet_load_rejects_missing_required_and_unknown_columns() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(&store, "unload.parquet", redshift_unload_parquet());
    let load = |table: &str, schema: Value, ignore_unknown_values: bool| {
        insert_load_job(
            &server,
            json!({
                "sourceUris": [uri("unload.parquet")],
                "destinationTable": {"datasetId": "analytics", "tableId": table},
                "sourceFormat": "PARQUET",
                "schema": schema,
                "ignoreUnknownValues": ignore_unknown_values,
            }),
        )
    };

    let missing_required = load(
        "missing_required",
        json!({"fields": [
            {"name": "event_ts", "type": "TIMESTAMP"},
            {"name": "region", "type": "STRING", "mode": "REQUIRED"},
        ]}),
        true,
    );
    let error = missing_required.status.error_result.expect("errorResult");
    assert!(error.message.contains("\"region\" is missing"), "{error:?}");

    let narrow_schema = json!({"fields": [{"name": "event_ts", "type": "TIMESTAMP"}]});
    let unknown = load("unknown", narrow_schema.clone(), false);
    let error = unknown.status.error_result.expect("errorResult");
    assert!(
        error
            .message
            .contains("\"event_date\" is not in the destination schema"),
        "{error:?}"
    );
    for table in ["missing_required", "unknown"] {
        let response = server.get_table("local-project", "analytics", table);
        assert_eq!(response.status, 404, "failed load must not create {table}");
    }

    let ignored = load("ignored", narrow_schema, true);
    assert!(ignored.status.error_result.is_none(), "{ignored:?}");
    assert_eq!(get_table(&server, "ignored").num_rows, "3");
}

#[test]
fn parquet_load_write_truncate_create_never_replaces_existing_rows() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, store) = new_server(&store_dir, &data_dir);
    put_object(&store, "unload.parquet", redshift_unload_parquet());
    create_table(&server, "staging", STAGING_SCHEMA);
    let insert = server.insert_rows(
        "local-project",
        "analytics",
        "staging",
        br#"{"rows":[{"json":{"Event_TS":"2000-01-01 00:00:00 UTC","event_date":"2000-01-01","name":"old"}}]}"#,
    );
    assert_eq!(insert.status, 200, "{}", insert.body_str());
    assert_eq!(get_table(&server, "staging").num_rows, "1");

    let load = |table: &str, create_disposition: &str| {
        let body = json!({"configuration": {"load": {
            "sourceUris": [uri("unload.parquet")],
            "destinationTable": {"datasetId": "analytics", "tableId": table},
            "sourceFormat": "PARQUET",
            "schema": serde_json::from_str::<Value>(STAGING_SCHEMA).unwrap(),
            "createDisposition": create_disposition,
            "writeDisposition": "WRITE_TRUNCATE",
        }}});
        server.insert_job("local-project", body.to_string().as_bytes())
    };
    let response = load("staging", "CREATE_NEVER");
    assert_eq!(response.status, 200, "{}", response.body_str());
    let rows = list_rows(&server, "staging");
    assert_eq!(rows.total_rows, "3");
    assert!(row_values(&rows).iter().all(|row| row[2] != json!("old")));
    assert_eq!(get_table(&server, "staging").num_rows, "3");

    let missing = load("missing", "CREATE_NEVER");
    assert_eq!(missing.status, 200, "{}", missing.body_str());
    let missing: JobResource = serde_json::from_slice(&missing.body).unwrap();
    assert_eq!(
        missing.status.error_result.map(|error| error.reason),
        Some("notFound".to_string())
    );
}

#[test]
fn parquet_upload_load_job_reads_multipart_media() {
    let (store_dir, data_dir) = (tempdir(), tempdir());
    let (server, _store) = new_server(&store_dir, &data_dir);
    let boundary = "parquet-boundary-6b1d";
    let metadata = r#"{"jobReference":{"jobId":"upload_parquet"},"configuration":{"load":{"destinationTable":{"datasetId":"analytics","tableId":"uploaded"},"sourceFormat":"PARQUET"}}}"#;
    let mut body = format!(
        "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{metadata}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n"
    )
    .into_bytes();
    body.extend(redshift_unload_parquet());
    body.extend(format!("\r\n--{boundary}--\r\n").into_bytes());
    let mut request = Request::new(
        "POST",
        "/upload/bigquery/v2/projects/local-project/jobs?uploadType=multipart",
        &body,
    );
    request.content_type = format!("multipart/related; boundary={boundary}");
    let response = routes::handle(&server, &request);
    assert_eq!(response.status, 200, "{}", response.body_str());
    let job: JobResource = serde_json::from_slice(&response.body).unwrap();
    assert!(job.status.error_result.is_none(), "job = {job:?}");
    let table = get_table(&server, "uploaded");
    assert_eq!(table.num_rows, "3");
    assert_eq!(table.schema.fields[0].field_type, "TIMESTAMP");
    assert_eq!(
        row_values(&list_rows(&server, "uploaded"))[0][0],
        json!("2024-01-02 03:04:05.123456 UTC")
    );
}

// --- minimal tempdir --------------------------------------------------------

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut dir = std::env::temp_dir();
    dir.push(format!("devcloud-bq-parquet-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}
