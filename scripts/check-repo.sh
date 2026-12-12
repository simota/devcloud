#!/usr/bin/env bash
# Repository rules that are cheap to check mechanically. Run by CI and `make check-repo`.
#   scripts/check-repo.sh                 # tree checks
#   COMMIT_RANGE=origin/main..HEAD scripts/check-repo.sh   # also check commit messages in the range
#   COMMIT_RANGE=unpushed scripts/check-repo.sh            # ... in commits not on any remote branch
#   scripts/check-repo.sh --commits-only                   # only the commit message check
set -uo pipefail
COMMITS_ONLY=false
[[ "${1:-}" == "--commits-only" ]] && COMMITS_ONLY=true

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

FAILED=0
fail() {
  printf '[FAIL] %s\n' "$1"
  shift
  for line in "$@"; do printf '  %s\n' "${line}"; done
  FAILED=$((FAILED + 1))
}
pass() { printf '[PASS] %s\n' "$1"; }

if ! ${COMMITS_ONLY}; then
# 1. Every shell script parses.
bad=()
while IFS= read -r f; do
  bash -n "${f}" 2>/dev/null || bad+=("${f}")
done < <(git ls-files 'scripts/*.sh' 'scripts/**/*.sh')
if ((${#bad[@]})); then fail "shell scripts parse (bash -n)" "${bad[@]}"; else pass "shell scripts parse"; fi

# 2. Acceptance gates: one per scripts/<svc>-autoloop/, each accepts the foundation and full stages
#    and rejects unknown stages, and the Makefile's VERIFY_SERVICES lists exactly those services.
bad=()
gates=()
for f in scripts/*-autoloop/verify.sh; do
  gates+=("$(basename "$(dirname "${f}")" -autoloop)")
  labels="$(awk '/^case "\$\{VERIFY_STAGE\}"/,/^esac/' "${f}" | grep -oE '^[[:space:]]+[a-z0-9|_*-]+\)' | tr -d ' )' | tr '|' '\n')"
  for stage in foundation full '*'; do
    grep -qxF -- "${stage}" <<<"${labels}" || bad+=("${f}: no '${stage})' branch in the VERIFY_STAGE case")
  done
done
if ((${#bad[@]})); then fail "acceptance gates accept foundation/full and reject unknown stages" "${bad[@]}"; else pass "acceptance gates expose foundation/full"; fi

make_services="$(sed -n 's/^VERIFY_SERVICES[[:space:]]*?=[[:space:]]*//p' Makefile | tr ' ' '\n' | sed '/^$/d' | sort)"
dir_services="$(printf '%s\n' "${gates[@]}" | sort)"
if [[ "${make_services}" != "${dir_services}" ]]; then
  fail "Makefile VERIFY_SERVICES matches scripts/*-autoloop" \
    "only in Makefile: $(comm -23 <(echo "${make_services}") <(echo "${dir_services}") | tr '\n' ' ')" \
    "only in scripts/: $(comm -13 <(echo "${make_services}") <(echo "${dir_services}") | tr '\n' ' ')"
else
  pass "Makefile VERIFY_SERVICES matches scripts/*-autoloop"
fi

# 3. Runtime data and generated loop state are never tracked.
tracked="$(git ls-files '.devcloud' '.devcloud/**' 'scripts/**/runner.log' 'scripts/**/runner.jsonl' \
  'scripts/**/state.env' 'scripts/**/progress.md' 'scripts/**/done.md' 'scripts/**/iteration-*.out' \
  'scripts/**/verify-*.out' 'target/**')"
if [[ -n "${tracked}" ]]; then
  mapfile -t lines <<<"${tracked}"
  fail "no tracked runtime data or generated state (git rm --cached them)" "${lines[@]}"
else
  pass "no tracked runtime data or generated state"
fi

# 4. The dashboard never renders raw HTML (React escapes everything else).
hits="$(git grep -nE 'dangerouslySetInnerHTML|\.innerHTML\b|\.outerHTML\b|insertAdjacentHTML' -- web/dashboard/src || true)"
if [[ -n "${hits}" ]]; then
  mapfile -t lines <<<"${hits}"
  fail "dashboard does not render raw HTML" "${lines[@]}"
else
  pass "dashboard does not render raw HTML"
fi

# 5. Repository paths cited in agent instructions and READMEs exist (catches text that went stale).
#    Checks `code` spans and relative Markdown links; runtime and build outputs are skipped.
bad=()
while IFS= read -r doc; do
  dir="$(dirname "${doc}")"
  while IFS= read -r ref; do
    path="${ref%%:*}"
    path="${path%%#*}"
    [[ "${path}" == *'<'* || "${path}" == *'*'* || "${path}" == *'$'* ]] && continue
    first="${path%%/*}"
    [[ -d "${first}" || -d "${dir}/${first}" ]] || continue  # only repo-rooted or doc-relative paths
    [[ -e "${path}" || -e "${dir}/${path}" ]] || bad+=("${doc}: \`${ref}\` does not exist")
  done < <(grep -oE '`[A-Za-z0-9_./<>*$-]+/[A-Za-z0-9_./<>*$:-]*`|\]\([A-Za-z0-9_./-]+(#[^)]*)?\)' "${doc}" |
    sed -E 's/^\]\(//; s/\)$//' | tr -d '`' |
    grep -vE '^(https?:|/|\./|\.devcloud|target/|gs:|s3:|dashboard/|api/|#)|/dist/' | sort -u)
done < <(git ls-files 'AGENTS.md' '**/AGENTS.md' 'CLAUDE.md' '**/CLAUDE.md' 'README.md' '**/README.md')
if ((${#bad[@]})); then fail "paths cited in AGENTS.md/CLAUDE.md/README.md exist" "${bad[@]}"; else pass "paths cited in AGENTS.md/CLAUDE.md/README.md exist"; fi

# 5b. Agent instructions stay single-sourced and small: every CLAUDE.md only imports its AGENTS.md, the root
#     AGENTS.md stays under 3000 bytes and scoped ones under 1200, gate directories hold only the gate, and
#     comments do not grow back references to the removed Go implementation. A rule that does not fit
#     belongs in a check here or in README.md, not in more instruction text.
bad=()
while IFS= read -r f; do
  [[ "$(cat "${f}")" == "@AGENTS.md" ]] || bad+=("${f}: must contain only '@AGENTS.md' (put the text in $(dirname "${f}")/AGENTS.md)")
  [[ -f "$(dirname "${f}")/AGENTS.md" ]] || bad+=("${f}: no AGENTS.md next to it")
done < <(git ls-files 'CLAUDE.md' '**/CLAUDE.md')
while IFS= read -r f; do
  limit=1200; [[ "${f}" == AGENTS.md ]] && limit=3000
  size=$(wc -c <"${f}")
  ((size <= limit)) || bad+=("${f}: ${size} bytes > ${limit}; move detail to README.md or turn the rule into a check")
done < <(git ls-files 'AGENTS.md' '**/AGENTS.md')
while IFS= read -r f; do
  bad+=("${f}: gate directories hold only verify.sh and its helpers (no goals, runners or loop state)")
done < <(git ls-files 'scripts/*-autoloop/*' | grep -vE '/(verify\.sh|verify_[a-z_]+\.py)$' || true)
while IFS= read -r hit; do
  bad+=("${hit}: describe the current behavior, not the old Go implementation")
done < <(git grep -nIiE '(the|our|old|legacy) go (version|implementation|code|server|binary)|ported from go|go parity' -- '*.rs' '*.ts' '*.tsx' || true)
if ((${#bad[@]})); then fail "agent instructions single-sourced and within budget" "${bad[@]}"; else pass "agent instructions single-sourced and within budget"; fi

# 6. Every config key the loader accepts is documented in README.md (one spelling of each alias group,
#    as the full dotted key, a backticked leaf, or a `leaf:` line in a YAML sample).
missing="$(python3 - <<'PY'
import re
src = open("orchestrator/src/config.rs").read()
readme = open("README.md").read()
for arm in re.findall(r'^\s*((?:"[A-Za-z0-9_.]+"\s*\|\s*)*"[A-Za-z0-9_.]+")\s*=>', src, re.M):
    keys = re.findall(r'"([A-Za-z0-9_.]+)"', arm)
    if not all("." in k for k in keys):
        continue
    def documented(k):
        leaf = k.rsplit(".", 1)[1]
        return k in readme or f"`{leaf}`" in readme or re.search(rf"^\s*{re.escape(leaf)}:", readme, re.M)
    if not any(documented(k) for k in keys):
        print(" | ".join(keys))
PY
)"
if [[ -n "${missing}" ]]; then
  mapfile -t lines <<<"${missing}"
  fail "config keys accepted by orchestrator/src/config.rs are documented in README.md" "${lines[@]}"
else
  pass "config keys are documented in README.md"
fi

fi

# 7. Commit messages: Conventional Commits subject, no attribution trailers (only when a range is given).
if [[ -n "${COMMIT_RANGE:-}" ]]; then
  bad=()
  range=("${COMMIT_RANGE}")
  [[ "${COMMIT_RANGE}" == unpushed ]] && range=(HEAD --not --remotes)
  if ! shas="$(git rev-list --no-merges --max-count=200 "${range[@]}" 2>&1)"; then
    bad+=("cannot resolve COMMIT_RANGE=${COMMIT_RANGE} (in CI, fetch the base branch with enough depth): ${shas}")
    shas=""
  fi
  while IFS= read -r sha; do
    subject="$(git log -1 --format=%s "${sha}")"
    body="$(git log -1 --format=%B "${sha}")"
    grep -qE '^(feat|fix|refactor|perf|test|docs|build|ci|chore|style|revert)(\([a-z0-9,/_-]+\))?!?: .+' <<<"${subject}" ||
      bad+=("${sha:0:9} subject is not 'type(scope): summary': ${subject}")
    grep -qiE '^(co-authored-by:|generated with \[?claude|🤖 generated)' <<<"${body}" &&
      bad+=("${sha:0:9} has a Co-Authored-By / generated-by line; remove it (git commit --amend)")
  done < <(printf '%s\n' "${shas}" | sed '/^$/d')
  if ((${#bad[@]})); then fail "commit messages in ${COMMIT_RANGE}" "${bad[@]}"; else pass "commit messages in ${COMMIT_RANGE}"; fi
fi

if ((FAILED)); then
  printf 'check-repo: %d check(s) failed\n' "${FAILED}"
  exit 1
fi
printf 'check-repo: all checks passed\n'
