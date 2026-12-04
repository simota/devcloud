"""Scaling probe: per-operation latency vs. stored-state size, via the real AWS SDK (boto3).

Usage: python3 bench_scale.py <ddb|ddbttl|sqs|s3> [sizes...]

For each size N it grows one table/queue/bucket to N entries (bulk load, not
measured), then times 200 sequential single operations (100 for S3 listings)
against that state. Prints JSON lines:
  {svc, op, n, count, p50_ms, p95_ms, p99_ms, mean_ms}
Requires a running `devcloud up` with default ports and relaxed auth.
"""
import json, sys, time, uuid, statistics
import boto3
from botocore.config import Config

CFG = Config(retries={"max_attempts": 1}, max_pool_connections=8)
KW = dict(region_name="us-east-1", aws_access_key_id="dev", aws_secret_access_key="dev", config=CFG)


def stats(svc, op, n, samples):
    s = sorted(samples)
    q = lambda p: s[min(len(s) - 1, int(p * len(s)))] * 1000
    print(json.dumps({"svc": svc, "op": op, "n": n, "count": len(s), "p50_ms": round(q(.5), 3),
                      "p95_ms": round(q(.95), 3), "p99_ms": round(q(.99), 3),
                      "mean_ms": round(statistics.mean(s) * 1000, 3)}), flush=True)


def timed(fn, k):
    out = []
    for i in range(k):
        t = time.perf_counter(); fn(i); out.append(time.perf_counter() - t)
    return out


def ddb(sizes, k=200, ttl=False):
    svc = "ddbttl" if ttl else "ddb"
    c = boto3.client("dynamodb", endpoint_url="http://127.0.0.1:18000", **KW)
    t = "bench-" + uuid.uuid4().hex[:8]
    c.create_table(TableName=t, BillingMode="PAY_PER_REQUEST",
                   AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                         {"AttributeName": "sk", "AttributeType": "S"}],
                   KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"},
                              {"AttributeName": "sk", "KeyType": "RANGE"}])
    if ttl:
        c.update_time_to_live(TableName=t, TimeToLiveSpecification={"AttributeName": "exp", "Enabled": True})
    exp = {"exp": {"N": str(int(time.time()) + 86400)}} if ttl else {}
    payload = "x" * 200
    n = 0
    for target in sizes:
        while n < target:
            reqs = [{"PutRequest": {"Item": {"pk": {"S": f"u{(n+j) % 100}"}, "sk": {"S": f"{n+j:08d}"},
                                             "v": {"S": payload}, "num": {"N": str(n + j)}, **exp}}}
                    for j in range(min(25, target - n))]
            c.batch_write_item(RequestItems={t: reqs}); n += len(reqs)
        stats(svc, "PutItem", n, timed(lambda i: c.put_item(TableName=t, Item={
            "pk": {"S": "probe"}, "sk": {"S": f"{i:08d}"}, "v": {"S": payload}}), k))
        stats(svc, "GetItem", n, timed(lambda i: c.get_item(TableName=t, Key={
            "pk": {"S": f"u{i % 100}"}, "sk": {"S": f"{(i * 97) % max(n,1):08d}"}}), k))
        stats(svc, "Query", n, timed(lambda i: c.query(TableName=t, KeyConditionExpression="pk = :p",
            ExpressionAttributeValues={":p": {"S": f"u{i % 100}"}}, Limit=20), k))
        stats(svc, "UpdateItem", n, timed(lambda i: c.update_item(TableName=t, Key={
            "pk": {"S": f"u{i % 100}"}, "sk": {"S": f"{(i * 97) % max(n,1):08d}"}},
            UpdateExpression="SET c = :c", ExpressionAttributeValues={":c": {"N": str(i)}}), k))


def sqs(sizes, k=200):
    c = boto3.client("sqs", endpoint_url="http://127.0.0.1:19324", **KW)
    url = c.create_queue(QueueName="bench-" + uuid.uuid4().hex[:8])["QueueUrl"]
    body = "m" * 256
    n = 0
    for target in sizes:
        while n < target:
            b = min(10, target - n)
            c.send_message_batch(QueueUrl=url, Entries=[{"Id": str(j), "MessageBody": body} for j in range(b)]); n += b
        stats("sqs", "SendMessage", n, timed(lambda i: c.send_message(QueueUrl=url, MessageBody=body), k))
        n += k
        def rd(i):
            r = c.receive_message(QueueUrl=url, MaxNumberOfMessages=1, VisibilityTimeout=60)
            for m in r.get("Messages", []):
                c.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
        stats("sqs", "Receive+Delete", n, timed(rd, k))
        n -= k


def s3(sizes, k=200):
    c = boto3.client("s3", endpoint_url="http://127.0.0.1:14566", **KW)
    b = "bench-" + uuid.uuid4().hex[:8]
    c.create_bucket(Bucket=b)
    data = b"d" * 1024
    import requests
    loader = requests.Session()  # bulk load without Expect: same for both builds, not measured
    n = 0
    for target in sizes:
        while n < target:
            r = loader.put(f"http://127.0.0.1:14566/{b}/data/{n:08d}", data=data); r.raise_for_status(); n += 1
        stats("s3", "PutObject", n, timed(lambda i: c.put_object(Bucket=b, Key=f"probe/{i:05d}", Body=data), k))
        stats("s3", "GetObject", n, timed(lambda i: c.get_object(Bucket=b, Key=f"data/{(i*97) % n:08d}")["Body"].read(), k))
        stats("s3", "HeadObject", n, timed(lambda i: c.head_object(Bucket=b, Key=f"data/{(i*97) % n:08d}"), k))
        stats("s3", "ListObjectsV2(prefix,100)", n, timed(lambda i: c.list_objects_v2(Bucket=b, Prefix="data/0000", MaxKeys=100), k // 2))
        # Selective prefix: 100 of the n keys match (a "directory" listing).
        stats("s3", "ListObjectsV2(selective)", n, timed(lambda i: c.list_objects_v2(Bucket=b, Prefix="data/000001", MaxKeys=1000), k // 2))


if __name__ == "__main__":
    svc = sys.argv[1]
    sizes = [int(x) for x in sys.argv[2:]] or [1000, 5000, 20000]
    {"ddb": ddb, "ddbttl": lambda z: ddb(z, ttl=True), "sqs": sqs, "s3": s3}[svc](sizes)
