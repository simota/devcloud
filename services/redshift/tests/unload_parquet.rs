//! `UNLOAD ... FORMAT AS PARQUET` and `MANIFEST [VERBOSE]` on the memory
//! engine, written to the shared local S3 store and read back with the
//! `parquet` crate.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use devcloud_redshift::{Config, Server};
use devcloud_s3::store::FileBucketStore;
use parquet::basic::{LogicalType, Repetition, TimeUnit, Type as PhysicalType};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;

const BUCKET: &str = "bucket";

fn temp_dir(tag: &str) -> std::path::PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "devcloud-redshift-unload-parquet-{tag}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn server_with_store(tag: &str) -> (Server, Arc<FileBucketStore>) {
    let store = Arc::new(FileBucketStore::new(temp_dir(tag)));
    store.create_bucket(BUCKET).expect("create bucket");
    let server = Server::new(Config {
        object_store: Some(Arc::clone(&store)),
        ..Config::default()
    });
    (server, store)
}

fn run(server: &Server, statements: &[&str]) {
    for statement in statements {
        server
            .execute_sql(statement)
            .unwrap_or_else(|e| panic!("execute {statement:?}: {e}"));
    }
}

fn object(store: &FileBucketStore, key: &str) -> Vec<u8> {
    store
        .get_object(BUCKET, key)
        .expect("get object")
        .unwrap_or_else(|| panic!("object {key} was not written"))
        .1
}

struct ParquetColumn {
    name: String,
    physical: PhysicalType,
    logical: Option<LogicalType>,
    repetition: Repetition,
}

fn read_parquet(tag: &str, bytes: &[u8]) -> (Vec<ParquetColumn>, Vec<Vec<(String, Field)>>) {
    let path = temp_dir(tag).join("read.parquet");
    std::fs::write(&path, bytes).expect("write parquet copy");
    let reader =
        SerializedFileReader::new(std::fs::File::open(&path).expect("open")).expect("parquet");
    let columns = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|c| ParquetColumn {
            name: c.name().to_string(),
            physical: c.physical_type(),
            logical: c.logical_type_ref().cloned(),
            repetition: c.self_type().get_basic_info().repetition(),
        })
        .collect();
    let rows = reader
        .get_row_iter(None)
        .expect("row iter")
        .map(|row| row.expect("row").into_columns())
        .collect();
    (columns, rows)
}

fn manifest(store: &FileBucketStore, key: &str) -> serde_json::Value {
    serde_json::from_slice(&object(store, key)).expect("manifest JSON")
}

fn timestamp_micros(text: &str) -> i64 {
    devcloud_redshift::sql_time::parse_timestamp(text)
        .expect("timestamp")
        .local_micros
}

fn date_days(text: &str) -> i32 {
    devcloud_redshift::sql_time::parse_date_days(text).expect("date") as i32
}

const ACTIVE_USER_UNLOAD: &str = "UNLOAD ('SELECT registration_id, sender_id, CONVERT_TIMEZONE(''Asia/Tokyo'', ''UTC'', access_time) AS access_time, create_date, DATE ''2026-12-01'' AS load_date FROM analysis.active_user WHERE (access_time >= TIMESTAMP ''2026-09-02 23:59:59'' OR sender_id IS NULL)')
TO 's3://bucket/table/dt=2026-12-01/run=r1/part_'
IAM_ROLE 'arn:aws:iam::123456789012:role/x'
FORMAT AS PARQUET
MANIFEST VERBOSE;";

fn create_active_user(server: &Server) {
    run(
        server,
        &[
            "create schema analysis",
            "create table analysis.active_user(registration_id varchar(64), sender_id varchar(64), access_time timestamp, create_date date)",
        ],
    );
}

#[test]
fn unload_parquet_manifest_verbose_memory_backend() {
    let (server, store) = server_with_store("verbose");
    create_active_user(&server);
    run(
        &server,
        &["insert into analysis.active_user values \
           ('r1', 's1', '2026-09-03 08:59:59.123456', '2026-01-02'), \
           ('r2', NULL, '2026-08-01 00:00:00', NULL), \
           ('r3', 's3', NULL, '2026-03-04'), \
           (NULL, 's4', '2026-09-03 00:00:00', '2026-05-06'), \
           ('r5', 's5', '2026-09-01 00:00:00', '2026-01-01'), \
           ('r6', NULL, NULL, '2026-07-07')"],
    );

    let result = server.execute_sql(ACTIVE_USER_UNLOAD).expect("UNLOAD");
    assert_eq!(result.tag, "UNLOAD");

    let data_key = "table/dt=2026-12-01/run=r1/part_0000_part_00.parquet";
    let data = object(&store, data_key);
    let (columns, rows) = read_parquet("verbose", &data);

    let shape: Vec<(&str, PhysicalType, Option<LogicalType>)> = columns
        .iter()
        .map(|c| (c.name.as_str(), c.physical, c.logical.clone()))
        .collect();
    assert_eq!(
        shape,
        vec![
            (
                "registration_id",
                PhysicalType::BYTE_ARRAY,
                Some(LogicalType::String)
            ),
            (
                "sender_id",
                PhysicalType::BYTE_ARRAY,
                Some(LogicalType::String)
            ),
            (
                "access_time",
                PhysicalType::INT64,
                Some(LogicalType::timestamp(false, TimeUnit::MICROS))
            ),
            ("create_date", PhysicalType::INT32, Some(LogicalType::Date)),
            ("load_date", PhysicalType::INT32, Some(LogicalType::Date)),
        ]
    );
    assert!(columns.iter().all(|c| c.repetition == Repetition::OPTIONAL));

    let str_field = |s: &str| Field::Str(s.to_string());
    let ts = |s: &str| Field::TimestampMicros(timestamp_micros(s));
    let date = |s: &str| Field::Date(date_days(s));
    let load = date("2026-12-01");
    let expected = vec![
        vec![
            str_field("r1"),
            str_field("s1"),
            ts("2026-09-02 23:59:59.123456"),
            date("2026-01-02"),
            load.clone(),
        ],
        vec![
            str_field("r2"),
            Field::Null,
            ts("2026-07-31 15:00:00"),
            Field::Null,
            load.clone(),
        ],
        vec![
            Field::Null,
            str_field("s4"),
            ts("2026-09-02 15:00:00"),
            date("2026-05-06"),
            load.clone(),
        ],
        vec![
            str_field("r6"),
            Field::Null,
            Field::Null,
            date("2026-07-07"),
            load,
        ],
    ];
    let values: Vec<Vec<Field>> = rows
        .iter()
        .map(|row| row.iter().map(|(_, v)| v.clone()).collect())
        .collect();
    assert_eq!(values, expected);
    assert_eq!(
        timestamp_micros("2026-09-02 23:59:59.123456"),
        1_788_393_599_123_456,
        "access_time must be exact to the microsecond"
    );

    let manifest = manifest(&store, "table/dt=2026-12-01/run=r1/part_manifest");
    let entries = manifest["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0]["url"],
        format!("s3://bucket/{data_key}").as_str()
    );
    assert_eq!(entries[0]["meta"]["content_length"], data.len() as u64);
    let record_total: u64 = entries
        .iter()
        .map(|e| e["meta"]["record_count"].as_u64().expect("record_count"))
        .sum();
    assert_eq!(record_total, rows.len() as u64);
    assert_eq!(rows.len(), 4);
    assert_eq!(
        manifest["schema"]["elements"],
        serde_json::json!([
            {"name": "registration_id", "type": {"base": "character varying"}},
            {"name": "sender_id", "type": {"base": "character varying"}},
            {"name": "access_time", "type": {"base": "timestamp without time zone"}},
            {"name": "create_date", "type": {"base": "date"}},
            {"name": "load_date", "type": {"base": "date"}},
        ])
    );
    assert_eq!(manifest["meta"]["content_length"], data.len() as u64);
    assert_eq!(manifest["meta"]["record_count"], 4);
}

#[test]
fn unload_parquet_zero_rows_writes_only_manifest() {
    let (server, store) = server_with_store("empty");
    create_active_user(&server);
    run(
        &server,
        &["insert into analysis.active_user values ('r5', 's5', '2026-09-01 00:00:00', '2026-01-01')"],
    );

    server.execute_sql(ACTIVE_USER_UNLOAD).expect("UNLOAD");

    let keys: Vec<String> = store
        .list_objects(BUCKET, "table/")
        .expect("list")
        .expect("bucket exists")
        .into_iter()
        .map(|o| o.key)
        .collect();
    assert_eq!(keys, vec!["table/dt=2026-12-01/run=r1/part_manifest"]);
    let manifest = manifest(&store, "table/dt=2026-12-01/run=r1/part_manifest");
    assert_eq!(manifest["entries"], serde_json::json!([]));
    assert_eq!(
        manifest["schema"]["elements"].as_array().map(Vec::len),
        Some(5)
    );
    assert_eq!(manifest["meta"]["record_count"], 0);
}

#[test]
fn unload_parquet_maps_numeric_bool_and_timestamptz_with_ignored_options() {
    let (server, store) = server_with_store("types");
    run(
        &server,
        &[
            "create table public.typed(i2 smallint, i4 integer, i8 bigint, b boolean, f4 real, f8 double precision, n numeric(10,2), c char(3), t timestamptz)",
            "insert into public.typed values (-2, 4, 3000000000, true, 1.5, 2.25, 12.34, 'abc', '2026-09-03 08:59:59.5+09'), \
             (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
            "unload ('select * from public.typed') to 's3://bucket/typed/' \
             credentials 'aws_access_key_id=x;aws_secret_access_key=y' allowoverwrite \
             parallel off maxfilesize as 100 mb region 'us-east-1' extension 'parquet' \
             parquet manifest",
        ],
    );

    let data = object(&store, "typed/0000_part_00.parquet");
    let (columns, rows) = read_parquet("types", &data);
    let shape: Vec<(&str, PhysicalType, Option<LogicalType>)> = columns
        .iter()
        .map(|c| (c.name.as_str(), c.physical, c.logical.clone()))
        .collect();
    assert_eq!(
        shape,
        vec![
            (
                "i2",
                PhysicalType::INT32,
                Some(LogicalType::integer(16, true))
            ),
            (
                "i4",
                PhysicalType::INT32,
                Some(LogicalType::integer(32, true))
            ),
            (
                "i8",
                PhysicalType::INT64,
                Some(LogicalType::integer(64, true))
            ),
            ("b", PhysicalType::BOOLEAN, None),
            ("f4", PhysicalType::FLOAT, None),
            ("f8", PhysicalType::DOUBLE, None),
            ("n", PhysicalType::BYTE_ARRAY, Some(LogicalType::String)),
            ("c", PhysicalType::BYTE_ARRAY, Some(LogicalType::String)),
            (
                "t",
                PhysicalType::INT64,
                Some(LogicalType::timestamp(true, TimeUnit::MICROS))
            ),
        ]
    );
    let values: Vec<Vec<Field>> = rows
        .iter()
        .map(|row| row.iter().map(|(_, v)| v.clone()).collect())
        .collect();
    assert_eq!(
        values,
        vec![
            vec![
                Field::Short(-2),
                Field::Int(4),
                Field::Long(3_000_000_000),
                Field::Bool(true),
                Field::Float(1.5),
                Field::Double(2.25),
                Field::Str("12.34".to_string()),
                Field::Str("abc".to_string()),
                Field::TimestampMicros(timestamp_micros("2026-09-02 23:59:59.5")),
            ],
            vec![Field::Null; 9],
        ]
    );

    assert_eq!(
        manifest(&store, "typed/manifest"),
        serde_json::json!({"entries": [{"url": "s3://bucket/typed/0000_part_00.parquet"}]})
    );
}

#[test]
fn unload_csv_honours_manifest_verbose() {
    let (server, store) = server_with_store("csv");
    run(
        &server,
        &[
            "create table public.events(id integer, payload varchar(16))",
            "insert into public.events values (2, 'b'), (1, 'a')",
            "unload ('select * from public.events order by id') to 's3://bucket/csv/events_' \
             iam_role default csv manifest verbose",
        ],
    );
    let data = object(&store, "csv/events_000");
    assert_eq!(String::from_utf8(data.clone()).unwrap(), "1,a\n2,b\n");
    let manifest = manifest(&store, "csv/events_manifest");
    assert_eq!(
        manifest["entries"],
        serde_json::json!([{
            "url": "s3://bucket/csv/events_000",
            "meta": {"content_length": data.len(), "record_count": 2},
        }])
    );
    assert_eq!(
        manifest["schema"]["elements"],
        serde_json::json!([
            {"name": "id", "type": {"base": "integer"}},
            {"name": "payload", "type": {"base": "character varying"}},
        ])
    );
}

#[test]
fn unload_parquet_rejects_csv_only_options() {
    let (server, _store) = server_with_store("reject");
    run(&server, &["create table public.events(id integer)"]);
    let err = server
        .execute_sql(
            "unload ('select * from public.events') to 's3://bucket/x/' format parquet header",
        )
        .expect_err("HEADER with PARQUET must fail");
    assert!(
        err.to_string()
            .contains("HEADER is not supported with PARQUET"),
        "unexpected error: {err}"
    );
}
