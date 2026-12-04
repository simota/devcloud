//! The per-request TTL sweep skips tables whose smallest TTL value is still in
//! the future. Items must nonetheless expire exactly when the full sweep would
//! expire them, including items written after the bound was computed and
//! after the TTL attribute changes.

use devcloud_dynamodb::server::{Config, Server};
use serde_json::{json, Value};

fn call(s: &mut Server, now: i64, op: &str, body: Value) -> Value {
    let out = s.dispatch(
        &format!("DynamoDB_20120810.{op}"),
        body.to_string().as_bytes(),
        "relaxed",
        None,
        now,
    );
    let v: Value = serde_json::from_slice(&out.body).unwrap_or(Value::Null);
    assert_eq!(out.status, 200, "{op}: {v}");
    v
}

fn present(s: &mut Server, now: i64, pk: &str) -> bool {
    call(
        s,
        now,
        "GetItem",
        json!({"TableName":"T","Key":{"pk":{"S":pk}}}),
    )
    .get("Item")
    .is_some()
}

fn put(s: &mut Server, now: i64, item: Value) {
    call(s, now, "PutItem", json!({"TableName":"T","Item":item}));
}

#[test]
fn skipped_sweeps_never_delay_an_expiry() {
    let mut s = Server::new(Config {
        region: "us-east-1".to_string(),
        auth_mode: "relaxed".to_string(),
        ..Default::default()
    });
    call(
        &mut s,
        0,
        "CreateTable",
        json!({"TableName":"T","BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}),
    );
    call(
        &mut s,
        0,
        "UpdateTimeToLive",
        json!({"TableName":"T",
        "TimeToLiveSpecification":{"AttributeName":"exp","Enabled":true}}),
    );
    put(&mut s, 10, json!({"pk":{"S":"a"},"exp":{"N":"1000"}}));
    put(&mut s, 10, json!({"pk":{"S":"b"},"exp":{"N":"500.5"}}));
    put(&mut s, 10, json!({"pk":{"S":"c"}}));
    put(
        &mut s,
        10,
        json!({"pk":{"S":"d"},"exp":{"S":"not a number"}}),
    );
    assert!(present(&mut s, 100, "a"));
    // Written after the bound was computed, expiring before everything else.
    put(&mut s, 200, json!({"pk":{"S":"e"},"exp":{"N":"300"}}));
    assert!(present(&mut s, 299, "e"));
    assert!(!present(&mut s, 300, "e"), "expires when exp <= now");
    assert!(present(&mut s, 500, "b"));
    assert!(!present(&mut s, 501, "b"));
    // An UpdateItem that lowers an existing item's TTL.
    call(
        &mut s,
        600,
        "UpdateItem",
        json!({"TableName":"T","Key":{"pk":{"S":"a"}},
        "UpdateExpression":"SET exp = :e","ExpressionAttributeValues":{":e":{"N":"650"}}}),
    );
    assert!(present(&mut s, 649, "a"));
    assert!(!present(&mut s, 650, "a"));
    // Switching the TTL attribute re-derives the bound.
    put(
        &mut s,
        700,
        json!({"pk":{"S":"f"},"exp":{"N":"5000"},"exp2":{"N":"800"}}),
    );
    call(
        &mut s,
        700,
        "UpdateTimeToLive",
        json!({"TableName":"T",
        "TimeToLiveSpecification":{"AttributeName":"exp2","Enabled":true}}),
    );
    assert!(present(&mut s, 799, "f"));
    assert!(!present(&mut s, 800, "f"));
    assert!(present(&mut s, 10_000, "c"));
    assert!(present(&mut s, 10_000, "d"));
}
