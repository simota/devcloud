//! Extended-protocol binary result formats over a real connection, driven
//! with the message sequence redshift_connector sends: Parse/Describe/Flush,
//! then Bind (binary parameters and result formats)/Execute/Sync.

mod common;

use std::sync::Arc;

use common::{read_test_message, wait_for_ready, write_test_startup, write_test_typed_message};
use devcloud_redshift::pg_types::{
    PG_TYPE_BOOL_OID, PG_TYPE_DATE_OID, PG_TYPE_FLOAT4_OID, PG_TYPE_INT2_OID, PG_TYPE_INT8_OID,
    PG_TYPE_NUMERIC_OID, PG_TYPE_TIMESTAMPTZ_OID, PG_TYPE_TIMESTAMP_OID, PG_TYPE_VARCHAR_OID,
};
use devcloud_redshift::pgwire_codec::{put_cstring, put_i16, put_i32};
use devcloud_redshift::{Config, Server};
use tokio::io::DuplexStream;

const SELECT_TYPED: &str =
    "select id, amount, ts, d, note, flag, small, ratio, tstz from public.typed where id = $1";

fn setup_server() -> Arc<Server> {
    let server = Server::new(Config::default());
    for statement in [
        "create table public.typed(id bigint, amount numeric(12,2), ts timestamp, d date, note varchar(32), flag boolean, small smallint, ratio real, tstz timestamptz)",
        "insert into public.typed values (1, -12.50, '1999-12-31 23:59:59.5', '1969-07-20', 'héllo', true, -7, 1.5, '2026-09-03 09:00:00+09')",
        "insert into public.typed values (2, 123456789.01, '2026-09-03 10:00:00.123456', '2026-12-01', NULL, false, 32767, -0.25, NULL)",
    ] {
        server
            .execute_sql(statement)
            .unwrap_or_else(|err| panic!("setup {statement:?}: {err}"));
    }
    Arc::new(server)
}

async fn connect(server: &Arc<Server>) -> DuplexStream {
    let (mut client, server_conn) = tokio::io::duplex(1 << 16);
    let conn_server = Arc::clone(server);
    tokio::spawn(async move { conn_server.handle_sql_conn(server_conn).await });
    write_test_startup(&mut client, &[("user", "dev"), ("database", "dev")])
        .await
        .expect("write startup");
    let _ = read_test_message(&mut client).await;
    write_test_typed_message(&mut client, b'p', b"dev\x00")
        .await
        .expect("write password");
    wait_for_ready(&mut client).await;
    client
}

async fn send(client: &mut DuplexStream, message_type: u8, body: &[u8]) {
    write_test_typed_message(client, message_type, body)
        .await
        .expect("write message");
}

/// Sends a message followed by Flush, as redshift_connector does.
async fn send_flushed(client: &mut DuplexStream, message_type: u8, body: &[u8]) {
    send(client, message_type, body).await;
    send(client, b'H', &[]).await;
}

async fn read_n(client: &mut DuplexStream, n: usize) -> Vec<(u8, Vec<u8>)> {
    let mut messages = Vec::with_capacity(n);
    for _ in 0..n {
        messages.push(read_test_message(client).await);
    }
    messages
}

async fn read_until_ready(client: &mut DuplexStream) -> Vec<(u8, Vec<u8>)> {
    let mut messages = Vec::new();
    loop {
        let message = read_test_message(client).await;
        let done = message.0 == b'Z';
        messages.push(message);
        if done {
            return messages;
        }
    }
}

fn types(messages: &[(u8, Vec<u8>)]) -> Vec<u8> {
    messages.iter().map(|(t, _)| *t).collect()
}

fn parse_body(name: &str, statement: &str, oids: &[i32]) -> Vec<u8> {
    let mut body = Vec::new();
    put_cstring(&mut body, name);
    put_cstring(&mut body, statement);
    put_i16(&mut body, oids.len() as i16);
    for oid in oids {
        put_i32(&mut body, *oid);
    }
    body
}

fn target_body(target: u8, name: &str) -> Vec<u8> {
    let mut body = vec![target];
    put_cstring(&mut body, name);
    body
}

/// A Bind with per-parameter formats/values (`None` = NULL) and result formats.
fn bind_body(
    statement: &str,
    param_formats: &[i16],
    params: &[Option<Vec<u8>>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut body = Vec::new();
    put_cstring(&mut body, "");
    put_cstring(&mut body, statement);
    put_i16(&mut body, param_formats.len() as i16);
    for format in param_formats {
        put_i16(&mut body, *format);
    }
    put_i16(&mut body, params.len() as i16);
    for param in params {
        match param {
            Some(bytes) => {
                put_i32(&mut body, bytes.len() as i32);
                body.extend_from_slice(bytes);
            }
            None => put_i32(&mut body, -1),
        }
    }
    put_i16(&mut body, result_formats.len() as i16);
    for format in result_formats {
        put_i16(&mut body, *format);
    }
    body
}

fn execute_body() -> Vec<u8> {
    let mut body = Vec::new();
    put_cstring(&mut body, "");
    put_i32(&mut body, 0);
    body
}

/// RowDescription → (name, type OID, format code) per column.
fn row_description(payload: &[u8]) -> Vec<(String, i32, i16)> {
    let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut pos = 2;
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        let end = pos + payload[pos..].iter().position(|b| *b == 0).unwrap();
        let name = String::from_utf8(payload[pos..end].to_vec()).unwrap();
        pos = end + 1 + 4 + 2;
        let oid = i32::from_be_bytes(payload[pos..pos + 4].try_into().unwrap());
        pos += 4 + 2 + 4;
        let format = i16::from_be_bytes([payload[pos], payload[pos + 1]]);
        pos += 2;
        columns.push((name, oid, format));
    }
    columns
}

fn data_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
    let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut pos = 2;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes(payload[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            values.push(None);
        } else {
            values.push(Some(payload[pos..pos + len as usize].to_vec()));
            pos += len as usize;
        }
    }
    values
}

fn command_tag(payload: &[u8]) -> String {
    String::from_utf8(payload[..payload.len() - 1].to_vec()).unwrap()
}

/// redshift_connector's choice: binary for every type it has a binary
/// reader for, text for numeric/date (no `server_protocol_version`).
const CONNECTOR_FORMATS: [i16; 9] = [1, 0, 1, 0, 1, 1, 1, 1, 1];

#[tokio::test]
async fn redshift_connector_sequence_returns_binary_values() {
    let server = setup_server();
    let mut client = connect(&server).await;

    send_flushed(
        &mut client,
        b'P',
        &parse_body("rc_stmt_1", SELECT_TYPED, &[PG_TYPE_INT8_OID]),
    )
    .await;
    send_flushed(&mut client, b'D', &target_body(b'S', "rc_stmt_1")).await;
    let described = read_n(&mut client, 3).await;
    assert_eq!(types(&described), b"1tT", "parse + describe statement");
    assert_eq!(
        described[1].1,
        [0, 1, 0, 0, 0, 20],
        "ParameterDescription echoes the Parse OIDs"
    );
    let columns = row_description(&described[2].1);
    assert_eq!(
        columns.iter().map(|(_, oid, _)| *oid).collect::<Vec<_>>(),
        [
            PG_TYPE_INT8_OID,
            PG_TYPE_NUMERIC_OID,
            PG_TYPE_TIMESTAMP_OID,
            PG_TYPE_DATE_OID,
            PG_TYPE_VARCHAR_OID,
            PG_TYPE_BOOL_OID,
            PG_TYPE_INT2_OID,
            PG_TYPE_FLOAT4_OID,
            PG_TYPE_TIMESTAMPTZ_OID,
        ]
    );
    assert!(
        columns.iter().all(|(_, _, format)| *format == 0),
        "Describe on a statement reports text formats"
    );
    send(&mut client, b'S', &[]).await;
    assert_eq!(types(&read_until_ready(&mut client).await), b"Z");

    // Same named statement, executed twice (redshift_connector's cache).
    for (id, want) in [
        (
            1i64,
            vec![
                Some(1i64.to_be_bytes().to_vec()),
                Some(b"-12.50".to_vec()),
                Some((-500_000i64).to_be_bytes().to_vec()),
                Some(b"1969-07-20".to_vec()),
                Some("héllo".as_bytes().to_vec()),
                Some(vec![1]),
                Some((-7i16).to_be_bytes().to_vec()),
                Some(1.5f32.to_be_bytes().to_vec()),
                Some(841_708_800_000_000i64.to_be_bytes().to_vec()),
            ],
        ),
        (
            2i64,
            vec![
                Some(2i64.to_be_bytes().to_vec()),
                Some(b"123456789.01".to_vec()),
                Some(841_744_800_123_456i64.to_be_bytes().to_vec()),
                Some(b"2026-12-01".to_vec()),
                None,
                Some(vec![0]),
                Some(32_767i16.to_be_bytes().to_vec()),
                Some((-0.25f32).to_be_bytes().to_vec()),
                None,
            ],
        ),
    ] {
        send_flushed(
            &mut client,
            b'B',
            &bind_body(
                "rc_stmt_1",
                &[1],
                &[Some(id.to_be_bytes().to_vec())],
                &CONNECTOR_FORMATS,
            ),
        )
        .await;
        send_flushed(&mut client, b'E', &execute_body()).await;
        send(&mut client, b'S', &[]).await;
        let messages = read_until_ready(&mut client).await;
        assert_eq!(types(&messages), b"2DCZ", "bind/execute/sync for id {id}");
        assert_eq!(data_row(&messages[1].1), want, "row for id {id}");
        assert_eq!(command_tag(&messages[2].1), "SELECT 1");
    }
    let _ = write_test_typed_message(&mut client, b'X', &[]).await;
}

#[tokio::test]
async fn describe_portal_reports_bind_formats_and_numeric_is_binary() {
    let server = setup_server();
    let mut client = connect(&server).await;

    send(
        &mut client,
        b'P',
        &parse_body("", "select amount, d from public.typed where id = '1'", &[]),
    )
    .await;
    send(&mut client, b'B', &bind_body("", &[], &[], &[1])).await;
    send(&mut client, b'D', &target_body(b'P', "")).await;
    send(&mut client, b'E', &execute_body()).await;
    send(&mut client, b'S', &[]).await;
    let messages = read_until_ready(&mut client).await;
    assert_eq!(types(&messages), b"12TDCZ");
    let columns = row_description(&messages[2].1);
    assert_eq!(
        columns,
        [
            ("amount".to_string(), PG_TYPE_NUMERIC_OID, 1),
            ("d".to_string(), PG_TYPE_DATE_OID, 1),
        ],
        "Describe on a portal reflects the Bind formats"
    );
    let mut numeric = Vec::new();
    for half in [2i16, 0, 0x4000, 2, 12, 5000] {
        numeric.extend_from_slice(&half.to_be_bytes());
    }
    assert_eq!(
        data_row(&messages[3].1),
        [Some(numeric), Some((-11_122i32).to_be_bytes().to_vec()),]
    );
}

#[tokio::test]
async fn insert_reports_no_data_and_row_count_tag() {
    let server = setup_server();
    let mut client = connect(&server).await;

    send(
        &mut client,
        b'P',
        &parse_body(
            "ins",
            "insert into public.typed(id, note) values ($1, $2)",
            &[PG_TYPE_INT8_OID, PG_TYPE_VARCHAR_OID],
        ),
    )
    .await;
    send(&mut client, b'D', &target_body(b'S', "ins")).await;
    send(&mut client, b'S', &[]).await;
    let described = read_until_ready(&mut client).await;
    assert_eq!(types(&described), b"1tnZ", "INSERT has no row description");

    send(
        &mut client,
        b'B',
        &bind_body(
            "ins",
            &[1, 0],
            &[Some(3i64.to_be_bytes().to_vec()), Some(b"it's".to_vec())],
            &[],
        ),
    )
    .await;
    send(&mut client, b'E', &execute_body()).await;
    send(&mut client, b'S', &[]).await;
    let messages = read_until_ready(&mut client).await;
    assert_eq!(types(&messages), b"2CZ");
    assert_eq!(command_tag(&messages[1].1), "INSERT 0 1");

    let stored = server
        .execute_sql("select note from public.typed where id = '3'")
        .expect("select inserted row");
    assert_eq!(stored.rows, vec![vec!["it's".to_string()]]);
}

#[tokio::test]
async fn error_mid_sequence_waits_for_sync_before_ready() {
    let server = setup_server();
    let mut client = connect(&server).await;

    send_flushed(&mut client, b'B', &bind_body("missing", &[], &[], &[1])).await;
    let (message_type, _) = read_test_message(&mut client).await;
    assert_eq!(message_type, b'E');
    // Ignored until Sync: no response, and in particular no ReadyForQuery.
    send_flushed(&mut client, b'E', &execute_body()).await;
    send_flushed(&mut client, b'D', &target_body(b'P', "")).await;
    send(&mut client, b'S', &[]).await;
    assert_eq!(types(&read_until_ready(&mut client).await), b"Z");

    // A value that cannot be sent in binary fails the Execute cleanly.
    server
        .execute_sql("insert into public.typed(id, ts) values (9, 'not a time')")
        .expect("insert junk timestamp");
    send(
        &mut client,
        b'P',
        &parse_body("", "select ts from public.typed where id = '9'", &[]),
    )
    .await;
    send(&mut client, b'B', &bind_body("", &[], &[], &[1])).await;
    send(&mut client, b'E', &execute_body()).await;
    send(&mut client, b'S', &[]).await;
    let messages = read_until_ready(&mut client).await;
    assert_eq!(types(&messages), b"12EZ");
    assert!(
        !String::from_utf8_lossy(&messages[2].1).contains("not a time"),
        "error echoed the value"
    );
}
