#!/usr/bin/env bash
# Shared devcloud launcher helper for e2e / autoloop verify scripts: builds the
# Rust orchestrator (`devcloud-orchestrator`, binary `devcloud`) and copies it
# where the calling script expects it.
#
# Usage (after ROOT_DIR is defined):
#   source "${ROOT_DIR}/scripts/lib/devcloud-engine.sh"
#   devcloud_build "${TMP_DIR}/devcloud"   # build + place the launcher binary at $1
#   "${TMP_DIR}/devcloud" up
#
# Resolve the repository root from this file's location (scripts/lib/ -> repo root).
_devcloud_engine_root() {
  ( cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd )
}

# devcloud_build <dest>
#   Builds the devcloud CLI and copies it to <dest>.
devcloud_build() {
  local dest="$1"
  local root
  root="$(_devcloud_engine_root)"
  local target="${CARGO_TARGET_DIR:-target}"
  [[ "${target}" == /* ]] || target="${root}/${target}"
  ( cd "${root}" && cargo build --quiet -p devcloud-orchestrator ) || return 1
  cp "${target}/debug/devcloud" "${dest}"
}
