//! Journaled persistence (`state.journal` on top of `state.json`) must be an
//! invisible optimisation: the same operations persisted through the journal
//! and folded back into a snapshot (on reopen or `checkpoint`) produce a
//! `state.json` byte-identical to rewriting the snapshot on every write.

use devcloud_dynamodb::server::{Config, Server};

const NOW: i64 = 1_780_050_000;
const NOW_MILLIS: i64 = 1_780_050_000_123;

fn tempdir(tag: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "devcloud-ddb-journal-{tag}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

fn open(dir: &std::path::Path, threshold: u64) -> Server {
    let mut s = Server::new(Config {
        region: "us-east-1".to_string(),
        auth_mode: "relaxed".to_string(),
        storage_path: dir.to_string_lossy().to_string(),
        ..Default::default()
    });
    s.set_fixed_now(NOW);
    s.set_fixed_now_millis(NOW_MILLIS);
    s.set_journal_threshold(threshold);
    s
}

fn call(s: &mut Server, op: &str, body: String) -> Vec<u8> {
    let out = s.dispatch(
        &format!("DynamoDB_20120810.{op}"),
        body.as_bytes(),
        "relaxed",
        None,
        NOW,
    );
    assert_eq!(
        out.status,
        200,
        "{op} {body}: {}",
        String::from_utf8_lossy(&out.body)
    );
    out.body
}

/// A mixed workload: streams, a GSI, TTL expiry, conditional writes,
/// batch and transactional writes, and snapshot-only operations (table
/// creation, tagging) interleaved with item writes.
fn workload(s: &mut Server) {
    call(s, "CreateTable", r#"{"TableName":"T","BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"},{"AttributeName":"g","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
        "GlobalSecondaryIndexes":[{"IndexName":"byG","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],
        "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}}"#.to_string());
    for i in 0..40 {
        let g = if i % 3 == 0 {
            format!(r#","g":{{"S":"g{}"}}"#, i % 5)
        } else {
            String::new()
        };
        call(
            s,
            "PutItem",
            format!(
                r#"{{"TableName":"T","Item":{{"pk":{{"S":"p{}"}},"sk":{{"N":"{i}"}},"v":{{"S":"<v&{i}>"}}{g}}}}}"#,
                i % 4
            ),
        );
    }
    call(
        s,
        "UpdateTimeToLive",
        r#"{"TableName":"T","TimeToLiveSpecification":{"AttributeName":"exp","Enabled":true}}"#
            .to_string(),
    );
    for i in 0..10 {
        call(
            s,
            "UpdateItem",
            format!(
                r#"{{"TableName":"T","Key":{{"pk":{{"S":"p{}"}},"sk":{{"N":"{i}"}}}},"UpdateExpression":"SET c = :c, g = :g","ExpressionAttributeValues":{{":c":{{"N":"{i}"}},":g":{{"S":"u"}}}}}}"#,
                i % 4
            ),
        );
    }
    for i in 10..15 {
        call(
            s,
            "DeleteItem",
            format!(
                r#"{{"TableName":"T","Key":{{"pk":{{"S":"p{}"}},"sk":{{"N":"{i}"}}}},"ReturnValues":"ALL_OLD"}}"#,
                i % 4
            ),
        );
    }
    call(
        s,
        "CreateTable",
        r#"{"TableName":"U","BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}"#
            .to_string(),
    );
    call(s, "BatchWriteItem", r#"{"RequestItems":{
        "T":[{"PutRequest":{"Item":{"pk":{"S":"b"},"sk":{"N":"1"},"exp":{"N":"1"}}}},
             {"DeleteRequest":{"Key":{"pk":{"S":"p0"},"sk":{"N":"0"}}}}],
        "U":[{"PutRequest":{"Item":{"id":{"S":"u1"}}}},{"PutRequest":{"Item":{"id":{"S":"u2"}}}}]}}"#.to_string());
    call(s, "TransactWriteItems", r#"{"TransactItems":[
        {"Put":{"TableName":"U","Item":{"id":{"S":"u3"},"n":{"N":"3"}}}},
        {"Update":{"TableName":"T","Key":{"pk":{"S":"p1"},"sk":{"N":"1"}},"UpdateExpression":"SET g = :g","ExpressionAttributeValues":{":g":{"S":"tx"}}}},
        {"Delete":{"TableName":"U","Key":{"id":{"S":"u1"}}}}]}"#.to_string());
    call(s, "TagResource", r#"{"ResourceArn":"arn:aws:dynamodb:us-east-1:000000000000:table/U","Tags":[{"Key":"k","Value":"v"}]}"#.to_string());
    for i in 0..10 {
        call(
            s,
            "PutItem",
            format!(r#"{{"TableName":"U","Item":{{"id":{{"S":"late{i}"}}}}}}"#),
        );
    }
    // The next request expires the TTL'd item written by the batch.
    call(
        s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"last"}}}"#.to_string(),
    );
}

fn state(dir: &std::path::Path) -> Vec<u8> {
    std::fs::read(dir.join("state.json")).expect("read state.json")
}

#[test]
fn journal_matches_snapshot_every_write() {
    // Reference: snapshot on every write (the pre-journal behaviour).
    let reference_dir = tempdir("ref");
    let mut reference = open(&reference_dir, u64::MAX);
    workload(&mut reference);
    let want = state(&reference_dir);
    assert!(!reference_dir.join("state.journal").exists());

    // Journal every item write from the first snapshot on.
    let dir = tempdir("journal");
    let mut journaled = open(&dir, 0);
    workload(&mut journaled);
    let journal_len = std::fs::metadata(dir.join("state.journal")).unwrap().len();
    assert!(journal_len > 200, "item writes must have been journaled");
    assert_ne!(state(&dir), want, "state.json alone lags the journal");

    // Reopening replays the journal; the first snapshot it takes matches.
    let copy = tempdir("reopen");
    for f in ["state.json", "state.journal"] {
        std::fs::copy(dir.join(f), copy.join(f)).unwrap();
    }
    let mut reopened = open(&copy, 0);
    reopened.checkpoint().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&state(&copy)),
        String::from_utf8_lossy(&want)
    );

    // The live server folds the journal identically.
    journaled.checkpoint().unwrap();
    assert_eq!(state(&dir), want);

    // Reads see journaled data after a restart without a checkpoint.
    let copy2 = tempdir("reads");
    std::fs::copy(dir.join("state.json"), copy2.join("state.json")).unwrap();
    let mut s = open(&copy2, 0);
    call(
        &mut s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"after"}}}"#.to_string(),
    );
    drop(s);
    let mut s = open(&copy2, 0);
    let got = call(
        &mut s,
        "GetItem",
        r#"{"TableName":"U","Key":{"id":{"S":"after"}}}"#.to_string(),
    );
    assert!(String::from_utf8_lossy(&got).contains("after"));

    for d in [reference_dir, dir, copy, copy2] {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[test]
fn torn_journal_tail_is_dropped_and_journal_reset() {
    let dir = tempdir("torn");
    let mut s = open(&dir, 0);
    call(
        &mut s,
        "CreateTable",
        r#"{"TableName":"U","BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}"#
            .to_string(),
    );
    call(
        &mut s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"kept"}}}"#.to_string(),
    );
    drop(s);
    // A crash mid-append leaves a partial line.
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join("state.journal"))
        .unwrap()
        .write_all(br#"{"tables":[{"name":"U","descr"#)
        .unwrap();
    let mut s = open(&dir, 0);
    // The next write snapshots first instead of appending after the torn line.
    call(
        &mut s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"next"}}}"#.to_string(),
    );
    call(
        &mut s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"next2"}}}"#.to_string(),
    );
    drop(s);
    let mut s = open(&dir, 0);
    for id in ["kept", "next", "next2"] {
        let got = call(
            &mut s,
            "GetItem",
            format!(r#"{{"TableName":"U","Key":{{"id":{{"S":"{id}"}}}}}}"#),
        );
        assert!(String::from_utf8_lossy(&got).contains(id), "{id} lost");
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn small_state_keeps_state_json_current() {
    let dir = tempdir("small");
    let mut s = open(&dir, 256 * 1024);
    call(
        &mut s,
        "CreateTable",
        r#"{"TableName":"U","BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}"#
            .to_string(),
    );
    call(
        &mut s,
        "PutItem",
        r#"{"TableName":"U","Item":{"id":{"S":"x"}}}"#.to_string(),
    );
    assert!(String::from_utf8_lossy(&state(&dir)).contains(r#""S":"x""#));
    assert!(!dir.join("state.journal").exists());
    let _ = std::fs::remove_dir_all(dir);
}
