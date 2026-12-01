#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/devcloud-engine.sh"
cd "${ROOT_DIR}"

VERIFY_STAGE="${VERIFY_STAGE:-foundation}"

allocate_ports() {
  local bindings variable port
  bindings="$(python3 - <<'PY'
import os
import socket
from contextlib import ExitStack

names = (
    "BIGQUERY_VERIFY_PORT", "BIGQUERY_STORAGE_VERIFY_PORT", "DASHBOARD_VERIFY_PORT",
    "EVENT_RELAY_VERIFY_PORT", "GCS_VERIFY_PORT", "S3_VERIFY_PORT", "SMTP_VERIFY_PORT",
    "IMAP_VERIFY_PORT", "POP3_VERIFY_PORT", "MAIL_HTTP_VERIFY_PORT", "DYNAMODB_VERIFY_PORT",
    "DAX_VERIFY_PORT", "APP_AUTOSCALING_VERIFY_PORT", "REDIS_HTTP_VERIFY_PORT",
)
with ExitStack() as stack:
    for name in names:
        sock = stack.enter_context(socket.socket())
        sock.bind(("127.0.0.1", int(os.environ.get(name) or 0)))
        print(name, sock.getsockname()[1])
PY
)" || return 1
  while read -r variable port; do
    printf -v "${variable}" '%s' "${port}"
  done <<< "${bindings}"
  BIGQUERY_ENDPOINT="http://127.0.0.1:${BIGQUERY_VERIFY_PORT}"
  DASHBOARD_ENDPOINT="http://127.0.0.1:${DASHBOARD_VERIFY_PORT}"
}
PROJECT="${BIGQUERY_VERIFY_PROJECT:-devcloud}"
DATASET="${BIGQUERY_VERIFY_DATASET:-devcloud_loop}"
TABLE="${BIGQUERY_VERIFY_TABLE:-people}"
LOCATION="${BIGQUERY_VERIFY_LOCATION:-US}"


PASS=0
FAIL=0
TMP_DIR="$(mktemp -d)"
DEV_PID=""
VERIFY_OUT="${TMP_DIR}/verify.out"
VERIFY_ERR="${TMP_DIR}/verify.err"

cleanup() {
  if [[ -n "${DEV_PID}" ]]; then
    kill "${DEV_PID}" >/dev/null 2>&1 || true
    wait "${DEV_PID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${TMP_DIR}" && -d "${TMP_DIR}" ]]; then
    rm -rf "${TMP_DIR}"
  fi
}
trap cleanup EXIT

run_check() {
  local name="$1"
  shift
  if "$@" > "${VERIFY_OUT}" 2>"${VERIFY_ERR}"; then
    echo "[PASS] ${name}"
    PASS=$((PASS + 1))
  else
    echo "[FAIL] ${name}"
    grep -E '^test .* \.\.\. FAILED$' "${VERIFY_OUT}" || true
    sed 's/^/  stderr: /' "${VERIFY_ERR}" | tail -30
    FAIL=$((FAIL + 1))
  fi
}

wait_for_http() {
  local url="$1"
  local deadline=$((SECONDS + 12))
  until curl -fsS "${url}" >/dev/null 2>&1; do
    if [[ -n "${DEV_PID}" ]] && ! kill -0 "${DEV_PID}" 2>/dev/null; then
      if [[ -n "${TMP_DIR}" && -f "${TMP_DIR}/devcloud-up.log" ]]; then
        sed 's/^/[bigquery-verify] devcloud: /' "${TMP_DIR}/devcloud-up.log" >&2
      fi
      return 1
    fi
    if (( SECONDS >= deadline )); then
      if [[ -n "${TMP_DIR}" && -f "${TMP_DIR}/devcloud-up.log" ]]; then
        sed 's/^/[bigquery-verify] devcloud: /' "${TMP_DIR}/devcloud-up.log" >&2
      fi
      return 1
    fi
    sleep 0.2
  done
}

wait_for_bigquery() {
  wait_for_http "${BIGQUERY_ENDPOINT}/bigquery/v2/projects"
}

json_post() {
  local url="$1"
  local payload="$2"
  curl -fsS \
    -X POST \
    -H 'Content-Type: application/json' \
    -H 'Authorization: Bearer devcloud-test-token' \
    --data "${payload}" \
    "${url}"
}

json_get() {
  local url="$1"
  curl -fsS \
    -H 'Authorization: Bearer devcloud-test-token' \
    "${url}"
}

json_patch() {
  local url="$1"
  local payload="$2"
  curl -fsS \
    -X PATCH \
    -H 'Content-Type: application/json' \
    -H 'Authorization: Bearer devcloud-test-token' \
    --data "${payload}" \
    "${url}"
}

json_delete() {
  local url="$1"
  curl -fsS \
    -X DELETE \
    -H 'Authorization: Bearer devcloud-test-token' \
    "${url}"
}

start_devcloud() {
  devcloud_build "${TMP_DIR}/devcloud" || return 1
  allocate_ports || return 1
  mkdir -p "${TMP_DIR}/.devcloud"
  cat > "${TMP_DIR}/.devcloud/config.yaml" <<EOF
project: bigquery-e2e

server:
  smtpPort: ${SMTP_VERIFY_PORT}
  imapPort: ${IMAP_VERIFY_PORT}
  pop3Port: ${POP3_VERIFY_PORT}
  mailHttpPort: ${MAIL_HTTP_VERIFY_PORT}
  dashboardPort: ${DASHBOARD_VERIFY_PORT}
  eventRelayPort: ${EVENT_RELAY_VERIFY_PORT}
  appAutoScalingPort: ${APP_AUTOSCALING_VERIFY_PORT}
  s3Port: ${S3_VERIFY_PORT}
  gcsPort: ${GCS_VERIFY_PORT}
  redisHttpPort: ${REDIS_HTTP_VERIFY_PORT}
  dynamodbPort: ${DYNAMODB_VERIFY_PORT}
  daxPort: ${DAX_VERIFY_PORT}
  bigqueryPort: ${BIGQUERY_VERIFY_PORT}
  bigqueryStoragePort: ${BIGQUERY_STORAGE_VERIFY_PORT}

auth:
  smtp:
    mode: off
  s3:
    mode: relaxed
    accessKeyId: dev
    secretAccessKey: dev
  gcs:
    mode: relaxed
    project: ${PROJECT}
  dynamodb:
    mode: relaxed
    accessKeyId: dev
    secretAccessKey: dev
  bigquery:
    mode: relaxed
    project: ${PROJECT}
    bearerToken: devcloud-test-token

storage:
  path: .devcloud/data

services:
  mail:
    enabled: true
    maxMessageBytes: 10485760
  s3:
    enabled: true
    region: us-east-1
  gcs:
    enabled: true
    project: ${PROJECT}
    location: ${LOCATION}
  dynamodb:
    enabled: true
    region: us-east-1
  bigquery:
    enabled: true
    project: ${PROJECT}
    location: ${LOCATION}
  redshift:
    enabled: false
  sqs:
    enabled: false
  pubsub:
    enabled: false
# Lambda / Cloud Run are not exercised here; keep them off their default ports.
  lambda:
    enabled: false
  cloudRun:
    enabled: false
  ssm:
    enabled: false
  sts:
    enabled: false
EOF

  (
    cd "${TMP_DIR}" || exit 1
    if [[ "${VERIFY_STAGE}" == query ]]; then
      exec "${TMP_DIR}/devcloud" up bigquery
    fi
    exec "${TMP_DIR}/devcloud" up
  ) >"${TMP_DIR}/devcloud-up.log" 2>&1 &
  DEV_PID="$!"
}

assert_bigquery_design_contract() {
  test -f docs/design-bigquery-compat.md &&
    env -u RIPGREP_CONFIG_PATH rg -q 'BigQuery Compatibility Design|REST API|jobs\.query|tabledata\.insertAll|datasets\.insert|GoogleSQL|AC-001' docs/design-bigquery-compat.md
}

assert_bigquery_config_shape() {
  cargo test --locked -p devcloud-orchestrator --bin devcloud \
    config::tests::bigquery_storage_port_round_trips_and_defaults_on_old_configs -- --exact |
    grep -F '1 passed'
}

bigquery_endpoint_starts() {
  start_devcloud || return 1
  wait_for_bigquery
}

require_bigquery() {
  local previous_failures="${FAIL}"
  run_check "BigQuery endpoint starts" bigquery_endpoint_starts
  [[ "${FAIL}" == "${previous_failures}" ]] || exit 1
}

dashboard_starts() {
  if [[ -z "${DEV_PID}" ]]; then
    start_devcloud || return 1
  fi
  wait_for_http "${DASHBOARD_ENDPOINT}/"
}

list_projects() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects" |
    grep -q "\"projectId\"[[:space:]]*:[[:space:]]*\"${PROJECT}\""
}

create_dataset() {
  json_post "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets" "{
    \"datasetReference\":{\"projectId\":\"${PROJECT}\",\"datasetId\":\"${DATASET}\"},
    \"location\":\"${LOCATION}\",
    \"friendlyName\":\"Devcloud Loop Dataset\"
  }" | grep -q "\"datasetId\"[[:space:]]*:[[:space:]]*\"${DATASET}\""
}

get_dataset() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}" |
    grep -q "\"datasetId\"[[:space:]]*:[[:space:]]*\"${DATASET}\""
}

patch_dataset() {
  json_patch "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}" '{
    "description":"updated by devcloud BigQuery autoloop"
  }' | grep -q 'updated by devcloud BigQuery autoloop'
}

list_datasets() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets" |
    grep -q "\"datasetId\"[[:space:]]*:[[:space:]]*\"${DATASET}\""
}

create_table() {
  json_post "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables" "{
    \"tableReference\":{\"projectId\":\"${PROJECT}\",\"datasetId\":\"${DATASET}\",\"tableId\":\"${TABLE}\"},
    \"schema\":{\"fields\":[
      {\"name\":\"id\",\"type\":\"STRING\",\"mode\":\"REQUIRED\"},
      {\"name\":\"name\",\"type\":\"STRING\"},
      {\"name\":\"age\",\"type\":\"INTEGER\"},
      {\"name\":\"active\",\"type\":\"BOOLEAN\"}
    ]}
  }" | grep -q "\"tableId\"[[:space:]]*:[[:space:]]*\"${TABLE}\""
}

get_table() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables/${TABLE}" |
    grep -q "\"tableId\"[[:space:]]*:[[:space:]]*\"${TABLE}\""
}

patch_table() {
  json_patch "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables/${TABLE}" '{
    "description":"updated by devcloud BigQuery autoloop"
  }' | grep -q 'updated by devcloud BigQuery autoloop'
}

list_tables() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables" |
    grep -q "\"tableId\"[[:space:]]*:[[:space:]]*\"${TABLE}\""
}

insert_rows() {
  json_post "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables/${TABLE}/insertAll" '{
    "skipInvalidRows":false,
    "ignoreUnknownValues":false,
    "rows":[
      {"insertId":"row-1","json":{"id":"1","name":"Ada","age":37,"active":true}},
      {"insertId":"row-2","json":{"id":"2","name":"Grace","age":31,"active":true}}
    ]
  }' | grep -q '"kind"'
}

list_rows() {
  json_get "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables/${TABLE}/data?maxResults=10" |
    grep -q 'Ada'
}

verify_jobs() {
  python3 -I scripts/bigquery-autoloop/verify_jobs.py \
    "${BIGQUERY_ENDPOINT}" "${PROJECT}" "${DATASET}" "${TABLE}" "${LOCATION}"
}

dashboard_bigquery_api() {
  dashboard_starts || return 1
  curl -fsS "${DASHBOARD_ENDPOINT}/api/services" | grep -q 'bigquery' &&
    curl -fsS "${DASHBOARD_ENDPOINT}/api/bigquery/status" | grep -q 'bigquery' &&
    curl -fsS "${DASHBOARD_ENDPOINT}/api/bigquery/projects" | grep -q "${PROJECT}"
}

dashboard_bigquery_page() {
  dashboard_starts || return 1
  curl -fsS "${DASHBOARD_ENDPOINT}/dashboard/bigquery" |
    grep -Eq 'BigQuery|bigquery|devcloud'
}

delete_table() {
  json_delete "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}/tables/${TABLE}" >/dev/null
}

delete_dataset() {
  json_delete "${BIGQUERY_ENDPOINT}/bigquery/v2/projects/${PROJECT}/datasets/${DATASET}?deleteContents=true" >/dev/null
}

case "${VERIFY_STAGE}" in
  foundation)
    run_check "BigQuery design contract exists" assert_bigquery_design_contract
    run_check "CLI help works" cargo run -p devcloud-orchestrator -- help
    run_check "all Rust tests pass" cargo test --workspace
    ;;
  config)
    run_check "BigQuery config shape exists" assert_bigquery_config_shape
    run_check "all Rust tests pass" cargo test --workspace
    ;;
  server)
    require_bigquery
    run_check "projects list works" list_projects
    ;;
  catalog)
    require_bigquery
    run_check "datasets.insert works" create_dataset
    run_check "datasets.get works" get_dataset
    run_check "datasets.patch works" patch_dataset
    run_check "datasets.list works" list_datasets
    run_check "tables.insert works" create_table
    run_check "tables.get works" get_table
    run_check "tables.patch works" patch_table
    run_check "tables.list works" list_tables
    ;;
  tabledata)
    require_bigquery
    run_check "datasets.insert works" create_dataset
    run_check "tables.insert works" create_table
    run_check "tabledata.insertAll works" insert_rows
    run_check "tabledata.list works" list_rows
    ;;
  query)
    require_bigquery
    run_check "datasets.insert works" create_dataset
    run_check "tables.insert works" create_table
    run_check "tabledata.insertAll works" insert_rows
    run_check "query results and named job retries use the original job" verify_jobs
    ;;
  dashboard)
    require_bigquery
    run_check "BigQuery dashboard APIs work" dashboard_bigquery_api
    run_check "BigQuery dashboard page works" dashboard_bigquery_page
    ;;
  full)
    run_check "BigQuery design contract exists" assert_bigquery_design_contract
    run_check "BigQuery config shape exists" assert_bigquery_config_shape
    run_check "all Rust tests pass" cargo test --workspace
    require_bigquery
    run_check "projects list works" list_projects
    run_check "datasets.insert works" create_dataset
    run_check "datasets.get works" get_dataset
    run_check "datasets.patch works" patch_dataset
    run_check "datasets.list works" list_datasets
    run_check "tables.insert works" create_table
    run_check "tables.get works" get_table
    run_check "tables.patch works" patch_table
    run_check "tables.list works" list_tables
    run_check "tabledata.insertAll works" insert_rows
    run_check "tabledata.list works" list_rows
    run_check "query results and named job retries use the original job" verify_jobs
    run_check "BigQuery dashboard APIs work" dashboard_bigquery_api
    run_check "BigQuery dashboard page works" dashboard_bigquery_page
    run_check "tables.delete works" delete_table
    run_check "datasets.delete works" delete_dataset
    ;;
  *)
    echo "Unknown VERIFY_STAGE: ${VERIFY_STAGE}" >&2
    exit 2
    ;;
esac

echo "Verification complete: ${PASS} passed, ${FAIL} failed (stage=${VERIFY_STAGE})"
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
