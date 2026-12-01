#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/devcloud-engine.sh"
LOOP_DIR="${ROOT_DIR}/scripts/dashboard-design-renewal-autoloop"
cd "${ROOT_DIR}"

VERIFY_STAGE="${VERIFY_STAGE:-foundation}"
VERIFY_HOST="127.0.0.1"

allocate_ports() {
  local ports
  ports="$(python3 - <<'PY'
import os
import socket
from contextlib import ExitStack

with ExitStack() as held:
    ports = []
    for name in ("SMTP_VERIFY_PORT", "MAIL_HTTP_VERIFY_PORT", "EVENT_RELAY_VERIFY_PORT",
                 "DASHBOARD_VERIFY_PORT", "S3_VERIFY_PORT"):
        sock = held.enter_context(socket.socket())
        sock.bind(("127.0.0.1", int(os.environ.get(name) or 0)))
        ports.append(sock.getsockname()[1])
    print(*ports)
PY
)"
  read -r SMTP_VERIFY_PORT MAIL_HTTP_VERIFY_PORT EVENT_RELAY_VERIFY_PORT DASHBOARD_VERIFY_PORT S3_VERIFY_PORT <<< "${ports}"
  DASHBOARD_ENDPOINT="http://${VERIFY_HOST}:${DASHBOARD_VERIFY_PORT}"
}

PASS=0
FAIL=0
TMP_DIR="$(mktemp -d)"
DEV_PID=""
VERIFY_OUT="${TMP_DIR}/verify.out"
VERIFY_ERR="${TMP_DIR}/verify.err"

stop_devcloud() {
  if [[ -n "${DEV_PID}" ]]; then
    kill "${DEV_PID}" >/dev/null 2>&1 || true
    wait "${DEV_PID}" >/dev/null 2>&1 || true
  fi
}
trap 'rm -rf "${TMP_DIR}"' EXIT

run_check() {
  local name="$1"
  shift
  local status
  # Bash disables errexit throughout a function called as an if condition.
  set +e
  (
    set -Ee
    trap 'printf "Check failed at %s line %s\n" "${BASH_SOURCE[0]}" "${LINENO}" >&2' ERR
    "$@"
  ) > "${VERIFY_OUT}" 2>"${VERIFY_ERR}"
  status=$?
  set -e
  if [[ "${status}" -eq 0 ]]; then
    echo "[PASS] ${name}"
    PASS=$((PASS + 1))
  else
    echo "[FAIL] ${name}"
    tail -20 "${VERIFY_OUT}"
    sed 's/^/  stderr: /' "${VERIFY_ERR}" | tail -40
    FAIL=$((FAIL + 1))
  fi
}

finish() {
  if [[ "${FAIL}" -gt 0 ]]; then
    echo "[SUMMARY] ${PASS} passed, ${FAIL} failed"
    exit 1
  fi
  echo "[SUMMARY] ${PASS} passed, ${FAIL} failed"
}

wait_for_http() {
  local url="$1"
  local deadline=$((SECONDS + 12))
  until curl --max-time 2 -fsS "${url}" >/dev/null 2>&1; do
    if ! kill -0 "${DEV_PID}" 2>/dev/null; then
      tail -20 "${TMP_DIR}/devcloud-up.log" >&2
      return 1
    fi
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep 0.2
  done
}

assert_no_unsafe_react_rendering() {
  local status=0
  env -u RIPGREP_CONFIG_PATH rg -n 'dangerouslySetInnerHTML|innerHTML' web/dashboard/src || status=$?
  [[ "${status}" -eq 1 ]]
}

assert_loop_scripts_parse() {
  bash -n "${LOOP_DIR}/bootstrap.sh"
  bash -n "${LOOP_DIR}/run-loop.sh"
  bash -n "${LOOP_DIR}/recover.sh"
  bash -n "${LOOP_DIR}/verify.sh"
}

assert_footer_contract() {
  env -u RIPGREP_CONFIG_PATH rg -Uq '^NEXUS_LOOP_STATUS: READY\nNEXUS_LOOP_SUMMARY: \S' "${LOOP_DIR}/bootstrap.sh"
  tail -n 2 "${LOOP_DIR}/goal.md" |
    env -u RIPGREP_CONFIG_PATH rg -Uq '^NEXUS_LOOP_STATUS: (READY|CONTINUE|DONE)\nNEXUS_LOOP_SUMMARY: \S'
  env -u RIPGREP_CONFIG_PATH rg -Uq '^NEXUS_LOOP_STATUS: CONTINUE or DONE\nNEXUS_LOOP_SUMMARY: \S' "${LOOP_DIR}/run-loop.sh"
  env -u RIPGREP_CONFIG_PATH rg -Uq '^NEXUS_LOOP_STATUS: DONE\nNEXUS_LOOP_SUMMARY: \S' "${LOOP_DIR}/run-loop.sh"
}

rust_foundation() {
  cargo test --locked --workspace
}

dashboard_registry_tests() {
  cargo test --locked -p devcloud-dashboard --lib services::tests
}

react_build() {
  npm --prefix web/dashboard ci
  npm --prefix web/dashboard run build
}

start_devcloud() {
  devcloud_build "${TMP_DIR}/devcloud"
  allocate_ports
  mkdir -p "${TMP_DIR}/.devcloud"
  cat > "${TMP_DIR}/.devcloud/config.yaml" <<EOF
project: dashboard-renewal-verify

server:
  smtpPort: ${SMTP_VERIFY_PORT}
  imapPort: 0
  pop3Port: 0
  mailHttpPort: ${MAIL_HTTP_VERIFY_PORT}
  eventRelayPort: ${EVENT_RELAY_VERIFY_PORT}
  dashboardPort: ${DASHBOARD_VERIFY_PORT}
  s3Port: ${S3_VERIFY_PORT}

auth:
  smtp:
    mode: off
  s3:
    mode: relaxed
    accessKeyID: dev
    secretAccessKey: dev

storage:
  path: .devcloud/data

EOF

  (
    cd "${TMP_DIR}"
    exec "${TMP_DIR}/devcloud" up mail s3
  ) >"${TMP_DIR}/devcloud-up.log" 2>&1 &
  DEV_PID="$!"
}

api_smoke() {
  trap stop_devcloud EXIT
  start_devcloud
  wait_for_http "${DASHBOARD_ENDPOINT}/api/dashboard/services"
  curl --max-time 5 -fsS "${DASHBOARD_ENDPOINT}/" -o "${TMP_DIR}/index.html"
  grep -q 'devcloud Services' "${TMP_DIR}/index.html"
  local service redirect
  for service in mail s3; do
    redirect="$(curl --max-time 5 -fsS -o /dev/null -w '%{http_code} %{redirect_url}' "${DASHBOARD_ENDPOINT}/${service}")"
    [[ "${redirect}" == "301 ${DASHBOARD_ENDPOINT}/dashboard/${service}" ]]
    curl --max-time 5 -fsS "${DASHBOARD_ENDPOINT}/dashboard/${service}" -o "${TMP_DIR}/${service}.html"
    grep -q 'devcloud Dashboard' "${TMP_DIR}/${service}.html"
  done
  curl --max-time 5 -fsS "${DASHBOARD_ENDPOINT}/api/dashboard/services" -o "${TMP_DIR}/registry.json"
  curl --max-time 5 -fsS "${DASHBOARD_ENDPOINT}/api/messages" -o "${TMP_DIR}/messages.json"
  curl --max-time 5 -fsS "${DASHBOARD_ENDPOINT}/api/s3/buckets" -o "${TMP_DIR}/buckets.json"
  python3 - "${TMP_DIR}" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
services = {item["id"]: item for item in json.loads((root / "registry.json").read_text())["services"]}
for name in ("mail", "s3"):
    if services[name]["status"] != "running" or services[name]["path"] != f"/dashboard/{name}":
        sys.exit(f"Unexpected dashboard registry entry for {name}")
if services["gcs"]["status"] != "disabled":
    sys.exit("Disabled GCS was advertised as running")
for collection in ("messages", "buckets"):
    if json.loads((root / f"{collection}.json").read_text())[collection] != []:
        sys.exit(f"Expected an empty {collection} list in the fresh workspace")
PY
}

case "${VERIFY_STAGE}" in
  foundation)
    run_check "Loop scripts parse" assert_loop_scripts_parse
    run_check "Footer contract is present" assert_footer_contract
    run_check "compatibility foundation passes" rust_foundation
    run_check "Dashboard registry tests pass" dashboard_registry_tests
    ;;
  react-build)
    run_check "React dashboard builds" react_build
    run_check "No unsafe React rendering helpers" assert_no_unsafe_react_rendering
    ;;
  api-smoke)
    run_check "Dashboard API smoke passes" api_smoke
    ;;
  full)
    run_check "Loop scripts parse" assert_loop_scripts_parse
    run_check "Footer contract is present" assert_footer_contract
    run_check "compatibility foundation passes" rust_foundation
    run_check "Dashboard registry tests pass" dashboard_registry_tests
    run_check "React dashboard builds" react_build
    run_check "No unsafe React rendering helpers" assert_no_unsafe_react_rendering
    run_check "Dashboard API smoke passes" api_smoke
    ;;
  *)
    echo "Unknown VERIFY_STAGE=${VERIFY_STAGE}" >&2
    exit 2
    ;;
esac

finish
