"""Sustained-write probe: tail latency and throughput over many writes, so that
periodic journal compaction (a full state.json rewrite) shows up in the
distribution instead of hiding between 200-sample probes.

Usage: python3 bench_sustained.py <ddb|sqs> <preload> <writes>
Prints one JSON line with p50/p99/p99.9/max latency and writes/second.
Requires a running `devcloud up` with default ports and relaxed auth.
"""
import json, sys, time, uuid
import boto3
from botocore.config import Config

KW = dict(region_name="us-east-1", aws_access_key_id="dev", aws_secret_access_key="dev",
          config=Config(retries={"max_attempts": 1}))


def report(svc, preload, lat, wall):
    s = sorted(lat)
    q = lambda p: round(s[min(len(s) - 1, int(p * len(s)))] * 1000, 3)
    print(json.dumps({"svc": svc, "op": "sustained", "preload": preload, "writes": len(s),
                      "p50_ms": q(.5), "p99_ms": q(.99), "p999_ms": q(.999),
                      "max_ms": round(s[-1] * 1000, 3), "writes_per_s": round(len(s) / wall, 1)}),
          flush=True)


def ddb(preload, writes):
    c = boto3.client("dynamodb", endpoint_url="http://127.0.0.1:18000", **KW)
    t = "sus-" + uuid.uuid4().hex[:8]
    c.create_table(TableName=t, BillingMode="PAY_PER_REQUEST",
                   AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                   KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}])
    v = "x" * 200
    for n in range(0, preload, 25):
        c.batch_write_item(RequestItems={t: [{"PutRequest": {"Item": {"pk": {"S": f"p{n+j}"}, "v": {"S": v}}}}
                                             for j in range(min(25, preload - n))]})
    lat = []
    t0 = time.perf_counter()
    for i in range(writes):
        a = time.perf_counter()
        c.put_item(TableName=t, Item={"pk": {"S": f"w{i}"}, "v": {"S": v}})
        lat.append(time.perf_counter() - a)
    report("ddb", preload, lat, time.perf_counter() - t0)


def sqs(preload, writes):
    c = boto3.client("sqs", endpoint_url="http://127.0.0.1:19324", **KW)
    url = c.create_queue(QueueName="sus-" + uuid.uuid4().hex[:8])["QueueUrl"]
    body = "m" * 256
    for n in range(0, preload, 10):
        c.send_message_batch(QueueUrl=url, Entries=[{"Id": str(j), "MessageBody": body}
                                                    for j in range(min(10, preload - n))])
    lat = []
    t0 = time.perf_counter()
    for i in range(writes):
        a = time.perf_counter()
        c.send_message(QueueUrl=url, MessageBody=body)
        lat.append(time.perf_counter() - a)
    report("sqs", preload, lat, time.perf_counter() - t0)


if __name__ == "__main__":
    {"ddb": ddb, "sqs": sqs}[sys.argv[1]](int(sys.argv[2]), int(sys.argv[3]))
