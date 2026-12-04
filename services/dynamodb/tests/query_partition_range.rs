//! Query narrows a base-table query to its partition's key range (and drops
//! non-matching partitions before sorting). Those shortcuts must be
//! invisible: every page must equal what the unoptimised full-table walk
//! returns. Writing the partition conjunct second (`sk ... AND pk = :p`)
//! disables both shortcuts, giving the reference.

use devcloud_dynamodb::server::{Config, Server};
use serde_json::{json, Value};

fn call(s: &mut Server, op: &str, body: &Value) -> Value {
    let out = s.dispatch(
        &format!("DynamoDB_20120810.{op}"),
        body.to_string().as_bytes(),
        "relaxed",
        None,
        1_780_000_000,
    );
    let v: Value = serde_json::from_slice(&out.body).unwrap();
    assert_eq!(out.status, 200, "{op} {body}: {v}");
    v
}

fn pages(s: &mut Server, mut req: Value) -> Vec<Value> {
    let mut out = Vec::new();
    loop {
        let resp = call(s, "Query", &req);
        out.push(resp.clone());
        match resp.get("LastEvaluatedKey") {
            Some(k) => req["ExclusiveStartKey"] = k.clone(),
            None => return out,
        }
        assert!(out.len() < 100, "pagination must terminate");
    }
}

fn server(hash_only: bool) -> Server {
    let mut s = Server::new(Config {
        region: "us-east-1".to_string(),
        auth_mode: "relaxed".to_string(),
        ..Default::default()
    });
    let (defs, schema) = if hash_only {
        (
            json!([{"AttributeName":"pk","AttributeType":"S"}]),
            json!([{"AttributeName":"pk","KeyType":"HASH"}]),
        )
    } else {
        (
            json!([{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}]),
            json!([{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]),
        )
    };
    call(
        &mut s,
        "CreateTable",
        &json!({"TableName":"T","BillingMode":"PAY_PER_REQUEST",
                "AttributeDefinitions": defs, "KeySchema": schema}),
    );
    s
}

// Partition values chosen to stress the key-prefix encoding: shared
// prefixes, characters `wire_json` escapes, and JSON-significant ones.
const PARTITIONS: &[&str] = &["a", "ab", "a,b", "a]", "<x>&", "\"q\"", "é", ""];

#[test]
fn composite_key_pages_match_full_walk() {
    let mut s = server(false);
    for (p, pk) in PARTITIONS.iter().enumerate() {
        if pk.is_empty() {
            continue;
        }
        for i in 0..(7 + p) {
            let sk = format!("{}", (i as f64) * 1.5 - 3.0);
            call(
                &mut s,
                "PutItem",
                &json!({"TableName":"T",
                "Item":{"pk":{"S":pk},"sk":{"N":sk},"v":{"N":i.to_string()}}}),
            );
        }
    }
    for pk in PARTITIONS {
        for (cond, extra) in [
            ("sk >= :lo", json!({":lo":{"N":"-10"}})),
            ("sk > :lo", json!({":lo":{"N":"0"}})),
            (
                "sk BETWEEN :lo AND :hi",
                json!({":lo":{"N":"-1.5"},":hi":{"N":"4.5"}}),
            ),
        ] {
            for forward in [true, false] {
                for limit in [None, Some(1), Some(3)] {
                    let mut values = extra.clone();
                    values[":p"] = json!({"S": pk});
                    let mut fast = json!({"TableName":"T",
                        "KeyConditionExpression": format!("pk = :p AND {cond}"),
                        "ExpressionAttributeValues": values,
                        "ScanIndexForward": forward});
                    if let Some(l) = limit {
                        fast["Limit"] = json!(l);
                    }
                    let mut reference = fast.clone();
                    reference["KeyConditionExpression"] = json!(format!("{cond} AND pk = :p"));
                    assert_eq!(
                        pages(&mut s, fast.clone()),
                        pages(&mut s, reference),
                        "{fast}"
                    );
                }
            }
        }
    }
}

#[test]
fn hash_only_and_foreign_start_key_match_full_walk() {
    let mut s = server(true);
    for pk in PARTITIONS.iter().filter(|p| !p.is_empty()) {
        call(
            &mut s,
            "PutItem",
            &json!({"TableName":"T","Item":{"pk":{"S":pk}}}),
        );
    }
    for pk in PARTITIONS {
        let values = json!({":p":{"S":pk}});
        let fast = json!({"TableName":"T","KeyConditionExpression":"pk = :p",
            "ExpressionAttributeValues": values});
        // `#k` resolves to pk but is not written as the first conjunct.
        let reference = json!({"TableName":"T",
            "KeyConditionExpression":"attribute_exists(pk) AND #k = :p",
            "ExpressionAttributeNames":{"#k":"pk"},
            "ExpressionAttributeValues": values});
        assert_eq!(
            pages(&mut s, fast.clone()),
            pages(&mut s, reference.clone()),
            "{fast}"
        );
        // An ExclusiveStartKey from another partition: the walk resumes
        // after that key in table order, exactly as the full walk does.
        for start in ["a", "<x>&", "zzz"] {
            let mut f = fast.clone();
            f["ExclusiveStartKey"] = json!({"pk":{"S":start}});
            let mut r = reference.clone();
            r["ExclusiveStartKey"] = json!({"pk":{"S":start}});
            assert_eq!(call(&mut s, "Query", &f), call(&mut s, "Query", &r), "{f}");
        }
    }
}
