//! Journaled persistence (`state.journal` on top of `state.json`) must be an
//! invisible optimisation: replaying the journal after a restart yields
//! exactly the in-memory state the live server had, byte for byte once both
//! are folded into a snapshot.

use std::collections::BTreeMap;

use devcloud_sqs::{
    ChangeMessageVisibilityBatchEntry, Config, DeleteMessageBatchEntry, ReceiveMessageRequest,
    SendMessageBatchEntry, SendMessageRequest, Server,
};

fn tempdir(tag: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "devcloud-sqs-journal-{tag}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn open(dir: &std::path::Path, threshold: u64) -> Server {
    let mut s = Server::new(Config {
        region: "us-east-1".to_string(),
        account_id: "000000000000".to_string(),
        queue_url_host: "127.0.0.1:9324".to_string(),
        storage_path: dir.to_string_lossy().to_string(),
        ..Default::default()
    });
    s.set_journal_threshold(threshold);
    s
}

fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn send(s: &mut Server, url: &str, body: &str, group: &str) {
    s.send_message(&SendMessageRequest {
        queue_url: url.to_string(),
        message_body: body.to_string(),
        message_group_id: group.to_string(),
        message_deduplication_id: if group.is_empty() {
            String::new()
        } else {
            format!("d-{body}")
        },
        ..Default::default()
    })
    .expect("send");
}

fn receive(s: &mut Server, url: &str, n: i64, visibility: i64) -> Vec<String> {
    s.receive_messages(&ReceiveMessageRequest {
        queue_url: url.to_string(),
        max_number_of_messages: Some(n),
        visibility_timeout: Some(visibility),
        ..Default::default()
    })
    .expect("receive")
    .into_iter()
    .map(|m| m.receipt_handle)
    .collect()
}

/// Standard queue with a DLQ (maxReceiveCount=1), a FIFO queue with
/// deduplication, and every journaled operation kind, interleaved with
/// snapshot-only operations (queue creation, tagging).
fn workload(s: &mut Server) {
    let dlq = s
        .create_queue("dlq", &BTreeMap::new(), &BTreeMap::new())
        .unwrap();
    let src = s
        .create_queue(
            "src",
            &attrs(&[(
                "RedrivePolicy",
                &format!(
                    r#"{{"deadLetterTargetArn":"{}","maxReceiveCount":"1"}}"#,
                    dlq.arn
                ),
            )]),
            &BTreeMap::new(),
        )
        .unwrap();
    for i in 0..30 {
        send(s, &src.url, &format!("m{i}"), "");
    }
    // Received with visibility 0, so the next receive redrives them.
    let first = receive(s, &src.url, 10, 0);
    assert_eq!(first.len(), 10);
    let fifo = s
        .create_queue("f.fifo", &attrs(&[("FifoQueue", "true")]), &BTreeMap::new())
        .unwrap();
    for i in 0..5 {
        send(s, &fifo.url, &format!("f{i}"), "g");
    }
    send(s, &fifo.url, "f0", "g"); // deduplicated
    let handles = receive(s, &src.url, 10, 60);
    s.delete_message(&src.url, &handles[0]).unwrap();
    s.change_message_visibility(&src.url, &handles[1], 120)
        .unwrap();
    s.delete_message_batch(
        &src.url,
        &[
            DeleteMessageBatchEntry {
                id: "a".into(),
                receipt_handle: handles[2].clone(),
            },
            DeleteMessageBatchEntry {
                id: "b".into(),
                receipt_handle: "bogus".into(),
            },
        ],
    )
    .unwrap();
    s.change_message_visibility_batch(
        &src.url,
        &[ChangeMessageVisibilityBatchEntry {
            id: "c".into(),
            receipt_handle: handles[3].clone(),
            visibility_timeout: 5,
        }],
    )
    .unwrap();
    s.tag_queue(&src.url, &attrs(&[("k", "v")])).unwrap();
    s.send_message_batch(
        &src.url,
        &[
            SendMessageBatchEntry {
                id: "x".into(),
                message_body: "bx".into(),
                ..Default::default()
            },
            SendMessageBatchEntry {
                id: "y".into(),
                message_body: "by".into(),
                ..Default::default()
            },
        ],
    )
    .unwrap();
    let fh = receive(s, &fifo.url, 1, 30);
    s.delete_message(&fifo.url, &fh[0]).unwrap();
    // Cleanup on the next send drops the tombstones.
    send(s, &src.url, "after-cleanup", "");
    assert!(
        !receive(s, &dlq.url, 3, 30).is_empty(),
        "redrive must have happened"
    );
}

#[test]
fn replayed_journal_reproduces_live_state() {
    let dir = tempdir("live");
    let mut live = open(&dir, 0);
    workload(&mut live);
    let journal = std::fs::metadata(dir.join("state.journal")).unwrap().len();
    assert!(journal > 500, "message writes must have been journaled");

    let copy = tempdir("replay");
    for f in ["state.json", "state.journal"] {
        std::fs::copy(dir.join(f), copy.join(f)).unwrap();
    }
    let before = std::fs::read(dir.join("state.json")).unwrap();
    live.checkpoint().unwrap();
    let want = std::fs::read(dir.join("state.json")).unwrap();
    assert_ne!(before, want, "state.json alone lags the journal");

    let mut replayed = open(&copy, 0);
    assert!(replayed.load_err().is_none());
    replayed.checkpoint().unwrap();
    let got = std::fs::read(copy.join("state.json")).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(&want)
    );
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(copy);
}

#[test]
fn torn_tail_is_dropped_and_writes_continue() {
    let dir = tempdir("torn");
    let mut s = open(&dir, 0);
    let q = s
        .create_queue("q", &BTreeMap::new(), &BTreeMap::new())
        .unwrap();
    send(&mut s, &q.url, "kept", "");
    drop(s);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join("state.journal"))
        .unwrap()
        .write_all(br#"{"queues":[{"name":"q","seq"#)
        .unwrap();
    let mut s = open(&dir, 0);
    send(&mut s, &q.url, "next", "");
    send(&mut s, &q.url, "next2", "");
    drop(s);
    let mut s = open(&dir, 0);
    let mut bodies: Vec<String> = s
        .receive_messages(&ReceiveMessageRequest {
            queue_url: q.url.clone(),
            max_number_of_messages: Some(10),
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .map(|m| m.body)
        .collect();
    bodies.sort();
    assert_eq!(bodies, vec!["kept", "next", "next2"]);
    let _ = std::fs::remove_dir_all(dir);
}
