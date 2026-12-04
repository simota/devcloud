# perf-bench

Reproducible latency/scale probes for the stateful services (DynamoDB, SQS,
S3) as real SDK clients see them. Use these to compare two builds of
`devcloud` (baseline vs candidate) under the same conditions.

## What is measured

| Script | Question it answers |
|---|---|
| `bench_scale.py <ddb\|ddbttl\|sqs\|s3> sizes...` | How does a single sequential operation's latency (p50/p95/p99, 200 samples; 100 for S3 listings) change as the stored state grows to N entries? |
| `run_bench.sh <bin> <label> <svc> sizes...` | Same as above on a fresh workspace, plus server RSS / peak RSS, on-disk size and restart (reload) time. |
| `bench_sustained.py <ddb\|sqs> <preload> <writes>` | Throughput and tail latency (p99.9, max) over many writes, so periodic journal compaction shows up. |

The client is boto3 with retries disabled; requests are sequential (one
in flight), so latency = server time + local HTTP overhead. Bulk loading is
not measured.

## How to run an A/B

```sh
cargo build --release -p devcloud-orchestrator            # candidate
git worktree add /tmp/base <baseline-rev> && \
  (cd /tmp/base && cargo build --release -p devcloud-orchestrator)
# Measure in a quiet machine: no cargo build/test while measuring.
for svc in ddb ddbttl sqs s3; do
  bash scripts/perf-bench/run_bench.sh /tmp/base/target/release/devcloud base $svc 1000 5000 20000
  bash scripts/perf-bench/run_bench.sh target/release/devcloud new $svc 1000 5000 20000
done
```

`run_bench.sh` disables Redshift (its managed PostgreSQL needs `initdb`).
Default ports must be free.

## Trial rules learned while doing this

1. Never compile or run tests while measuring; one concurrent `cargo build`
   inflated p50 by 2-3x in the first baseline.
2. Compare builds on identical workloads, in the same session, back to back.
3. Small sample counts lie: a 20-sample S3 listing showed a +15% "regression"
   that disappeared at 100 samples. Report the sample count with each figure.
4. Measure restart time at the largest size whenever persistence changes.
   An O(records x messages) journal replay passed every functional test and
   only showed up as a 481 s restart at 100k messages.
5. Measure sustained writes as well as short probes, so that amortised costs
   (compaction) appear in the tail.
