#!/usr/bin/env bash
# Runs one scaling probe against a fresh workspace and reports resources.
#
#   scripts/perf-bench/run_bench.sh <devcloud-binary> <label> <ddb|ddbttl|sqs|s3> sizes...
#
# Creates $WORK_DIR/ws-<label>-<svc> (default WORK_DIR=/tmp/devcloud-perf),
# disables Redshift (needs PostgreSQL binaries), starts `devcloud up`, runs
# bench_scale.py, then prints one "resources" line: server RSS / peak RSS
# after the run, on-disk size of the service's data directory, and the time
# a restart takes until the service answers again (state reload).
# Run nothing else CPU-heavy on the machine while it measures.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
WORK_DIR=${WORK_DIR:-/tmp/devcloud-perf}
BIN=$(realpath "$1"); LABEL=$2; SVC=$3; shift 3
pkill -f "devcloud up"; sleep 1
WS=$WORK_DIR/ws-$LABEL-$SVC; rm -rf "$WS"; mkdir -p "$WS"; cd "$WS"
"$BIN" init >/dev/null
python3 - <<'P'
p='.devcloud/config.yaml'; s=open(p).read()
s=s.replace("  redshift:\n    enabled: true","  redshift:\n    enabled: false")
open(p,'w').write(s)
P
nohup "$BIN" up > "$WS/up.log" 2>&1 &
sleep 4
python3 "$HERE/bench_scale.py" "$SVC" "$@" | sed -u "s/^{/{\"label\": \"$LABEL\", /"
PID=$(pgrep -f "devcloud up" | head -1)
RSS=$(awk '/VmRSS/{print $2}' /proc/$PID/status); HWM=$(awk '/VmHWM/{print $2}' /proc/$PID/status)
case $SVC in ddb*) D=dynamodb; PORT=18000;; sqs) D=sqs; PORT=19324;; s3) D=s3; PORT=14566;; esac
DISK=$(du -sk .devcloud/data/$D | cut -f1)
pkill -f "devcloud up"; sleep 1
T0=$(date +%s.%N)
nohup "$BIN" up > "$WS/up2.log" 2>&1 &
until curl -s -o /dev/null -m 1 -X POST -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
    -H 'Content-Type: application/x-amz-json-1.0' -d '{}' "localhost:$PORT" 2>/dev/null; do sleep 0.05; done
T1=$(date +%s.%N)
RSS2=$(awk '/VmRSS/{print $2}' /proc/$(pgrep -f "devcloud up" | head -1)/status)
echo "{\"label\": \"$LABEL\", \"svc\": \"$SVC\", \"op\": \"resources\", \"rss_kb\": $RSS, \"hwm_kb\": $HWM, \"disk_kb\": $DISK, \"restart_s\": $(echo "$T1 - $T0" | bc), \"rss_after_restart_kb\": $RSS2}"
pkill -f "devcloud up"; sleep 1
