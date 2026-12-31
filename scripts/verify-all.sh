#!/usr/bin/env bash
# verify-all.sh — one quick, non-destructive verification command for a data-lab
# checkout (t_985605c8).
#
#   bash scripts/verify-all.sh                 # every check, from the repo root
#   bash scripts/verify-all.sh --root <dir>    # judge another checkout
#   bash scripts/verify-all.sh --list          # names + commands, runs nothing
#
# What it is: the offline half of the project's proof. It runs every check the
# CI static job (.github/workflows/data-lab-ci.yml) blocks on that needs only
# bash, python3 + PyYAML and git — the docs gates, the contract/structural
# guards, the credential/pin/seed guards, the 33 offline e2e-tree guards, the
# dbt column-coverage meta-check, the docs-counts guard, the data-rules
# contract and the D2 reach map — from a plain checkout, with no database, no
# container, no network and no change to any tracked file.
#
# What it needs: bash 4+, python3 with PyYAML (pip install pyyaml — on a host
# with no pip, stage a pure-python `yaml` package and set PYTHONPATH; prod/109's
# python3 3.13.5 has no PyYAML), git, and a git checkout of this repo. Nothing
# else — no dbt binary, no EDW, no credentials, and no docker DAEMON. It leaves
# gitignored outputs (`__pycache__/` dirs, `e2e-testing/{logs,logs-reset,stub,stub-reset}/`);
# `git status --porcelain` stays clean.
#
# ON A ROOT SLOT HOST (docker daemon reachable, /var/lib/data-lab/slot.json
# present — e.g. prod/109 as root): the checks are still safe, but for a
# reason worth stating. A few checks use the client-side `docker compose
# config` resolver (no daemon), and every fixture that would touch a container
# uses its own DOCKER_CMD / PATH stub. Defense in depth: when a slot host is
# detected this script exports DOCKER_HOST=unix:///nonexistent/verify-all.sock
# for every check, so any daemon call fails closed ("cannot connect") and
# cannot see or replace a slot container while `docker compose config` keeps
# working. That is the guard against the t_da0c28a0 incident, where
# e2e/test-secret-defaults.sh part 9 reached the real daemon through the
# superset-secret-key.sh seam and recreated prod/109's running `superset`
# container (`docker compose ... up -d --force-recreate superset`). Two
# consequences on a slot host: the data-rules guard (`column-profile-rules-
# guard`) reports SKIP unless host postgres server binaries exist, and the
# run prints one `NOTE  slot host detected` line saying daemon access is off.
#
# What it does NOT cover — three CI static-job blocking steps that need a tool
# this command does not require, then everything needing a live slot/warehouse:
#   * `ci/check_manifest_vs_dag_docs.py` and
#     `airflow/dags/tools/check_manifest_matches_files.py --project
#     airflow/dbt/grocery` — need a parsed manifest (`dbt-core` on PATH), but
#     no warehouse
#   * the shellcheck step (`shellcheck -S warning ci/dbt-build-ci.sh init.sh
#     scripts/check-conf-drift.sh scripts/verify-all.sh
#     ci/tests/test_check_conf_drift.sh`) — needs the shellcheck binary
#   * `bash e2e-testing/full-cycle.sh --verify` — the full slot verification
#     gate (Airflow, EDW row counts, marts, Superset, DOM scan, 8d controls)
#   * `dbt build` / `dbt test` against a real or throwaway postgres
#     (`ci/dbt-build-ci.sh`, GitHub's `dbt build (blocking)` job) and
#     `ci/check_semantic_columns.py` (needs the built marts in a warehouse)
#   * `data-tests/column_profile.py --host <slot>` — a live EDW profile; the
#     rules guard (`test-column-profile.sh`) only runs when a throwaway
#     postgres cluster is available, otherwise it is reported SKIP (on a slot
#     it runs in full-cycle phase 8d)
#   * the wiping full cycle (`full-cycle.sh`, `--no-wipe`) and the source reset
#     cycle — destructive, only on an explicit request
#   * `e2e-testing/verify-image-pins.sh --online` — live registry/container
#     comparison (needs a slot + network); the offline pin guard IS covered
#
# Exit status: 0 = every check passed (a SKIP is printed and counted, not a
# failure) | 1 = at least one check failed | 2 = bad invocation / missing
# prerequisite (python3, PyYAML, git, not a checkout).
set -uo pipefail

usage() {
  cat <<'EOF'
usage: bash scripts/verify-all.sh [--root DIR] [--list] [--help]

Runs the quick, offline, non-destructive verification checks from a data-lab
checkout: contract/structural guards, data-rules contract, docs gate, the
offline dags/tests static battery (incl. dbt column-test coverage) and the
offline e2e-testing tree guards.

  --root DIR   judge the checkout at DIR instead of this script's repo
  --list       print each check name and command, then exit
  --help       this message

Per-check lines are PASS / FAIL / SKIP, one per check, followed by a summary
line and the final VERIFY-ALL verdict. Logs are written to a fresh directory
under $TMPDIR (printed). Exit 0 = all passed (SKIP counted, not failed),
1 = any failed, 2 = bad invocation or missing prerequisite.
EOF
}

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
MODE=run
while [ $# -gt 0 ]; do
  case "$1" in
    --root)
      if [ $# -lt 2 ]; then echo "verify-all: --root needs a directory" >&2; exit 2; fi
      ROOT="$(cd "$2" 2>/dev/null && pwd)" || { echo "verify-all: bad --root: $2" >&2; exit 2; }
      shift 2 ;;
    --root=*)
      root_arg="${1#--root=}"
      ROOT="$(cd "$root_arg" 2>/dev/null && pwd)" || { echo "verify-all: bad --root: $root_arg" >&2; exit 2; }
      shift ;;
    --list) MODE=list; shift ;;
    -h|--help) usage; exit 0 ;;
    *)
      echo "verify-all: unknown argument: $1 (try --help)" >&2
      exit 2 ;;
  esac
done

if [ ! -f "$ROOT/AGENTS.md" ] || [ ! -d "$ROOT/airflow/dbt/grocery" ] || [ ! -d "$ROOT/e2e-testing" ]; then
  echo "verify-all: '$ROOT' is not a data-lab checkout (need AGENTS.md, airflow/dbt/grocery/, e2e-testing/)" >&2
  exit 2
fi

# --- the check registry: one name + one command each -------------------------
CHECK_NAMES=()
CHECK_CMDS=()
add_check() {
  CHECK_NAMES+=("$1")
  CHECK_CMDS+=("$2")
}

# data rules + dbt/contract/docs gates
add_check "data-rules-contract"    "python3 data-tests/column_profile.py --validate-rules"
add_check "dbt-package-contract"   "python3 airflow/dags/tests/test_manifest_vs_docs.py --packages-only"
add_check "docs-counts"            "python3 airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery"
add_check "reach-map"              "python3 scripts/check_reach_map.py"
add_check "dags-tests-static"      "python3 airflow/dags/tests/run_all.py --tier static --skip test_manifest_vs_docs.py --skip test_semantic_serve_spec.py"
add_check "semantic-serve-spec"    "python3 airflow/dags/tests/test_semantic_serve_spec.py"
add_check "dag-lint"               "python3 ci/lint_dags.py"
add_check "models-documented"      "python3 ci/check_models_documented.py"

# the CI guards' own self-tests (hermetic; no dbt, no warehouse)
add_check "manifest-docs-selftest" "python3 ci/tests/test_check_manifest_vs_dag_docs.py"
add_check "stale-manifest-selftest" "python3 ci/tests/test_check_manifest_matches_files.py"
add_check "raw-columns-selftest"   "python3 ci/tests/test_check_raw_columns_fresh.py"
add_check "conf-drift-selftest"    "bash ci/tests/test_check_conf_drift.sh"

# credential + pin guards (the first CI steps)
add_check "credential-edw-python"  "bash e2e-testing/test-edw-python-credential.sh"
add_check "credential-edw"         "bash e2e-testing/test-edw-credential.sh"
add_check "credential-superset-login" "bash e2e-testing/test-superset-login-credential.sh"
add_check "image-pin-guard"        "bash e2e-testing/test-image-pins.sh"

# per-guard contracts that have their own CI steps
add_check "reset-client-guard"     "python3 e2e-testing/test-verisim-reset-client.py"
add_check "pipeline-health-seed"   "python3 e2e-testing/test_pipeline_health_seed.py"
add_check "support-ops-seed"       "python3 e2e-testing/test_support_ops_seed.py"
add_check "dbt-deps-provisioning"  "bash e2e-testing/test-dbt-deps-provisioning.sh"

# the offline e2e-testing tree guards — the same 33 suites CI's
# "Offline e2e-tree guards (blocking)" step runs, in the same order.
E2E_OFFLINE_GUARDS=(
  test-accepted-sockets.sh
  test-armed-dags.sh
  test-cloudbeaver-seed.sh
  test-cve-scan.sh
  test-dataset-metadata-gate.sh
  test-dbt-permissions.sh
  test-dockhand-loopback.sh
  test-docs-gate.sh
  test-full-cycle-drain.sh
  test-full-cycle-guard.sh
  test-full-cycle-no-wipe.sh
  test-harness-quoting.sh
  test-health-probe-gate.sh
  test-init-sh-wipe-guard.sh
  test-install-trivy.sh
  test-pg-tls.sh
  test-raw-contract-gate.sh
  test-repair-timeclock-break-pairs.sh
  test-secret-bootstrap.sh
  test-secret-defaults.sh
  test-secret-defaults-slot-aware.sh
  test-secret-rotation-edw-minio.sh
  test-seed-chart-identity.sh
  test-seed-concurrent-writers.sh
  test-seed-lookup.sh
  test-slot-policy.sh
  test-source-pin.sh
  test-start-postgres-gate.sh
  test-start-registry-sentinel.sh
  test-start-support-step.sh
  test-superset-provisioning.sh
  test-superset-secret-rotation.sh
  test-verisim-reset-cycle.sh
)
for s in "${E2E_OFFLINE_GUARDS[@]}"; do
  add_check "e2e/${s%.sh}" "bash e2e-testing/$s"
done

# data-rules guard: proves every column_profile rule fires. It builds a
# throwaway postgres cluster (server binaries or docker), so it is a SKIP when
# the checkout host has neither — not a pass and not a failure.
add_check "column-profile-rules-guard" "bash e2e-testing/test-column-profile.sh"

if [ "$MODE" = list ]; then
  idx=0
  for n in "${CHECK_NAMES[@]}"; do
    printf '%-34s %s\n' "$n" "${CHECK_CMDS[$idx]}"
    idx=$((idx + 1))
  done
  printf '%d checks\n' "${#CHECK_NAMES[@]}"
  exit 0
fi

# --- prerequisites -----------------------------------------------------------
if ! command -v python3 >/dev/null 2>&1; then
  echo "verify-all: python3 is required" >&2
  exit 2
fi
if ! command -v git >/dev/null 2>&1; then
  echo "verify-all: git is required (several guards read the index/HEAD/.gitignore)" >&2
  exit 2
fi
if ! python3 -c 'import yaml' >/dev/null 2>&1; then
  echo "verify-all: PyYAML is required for the static dbt/contract battery" >&2
  echo "  (pip install pyyaml; with no pip, stage a pure-python yaml package and set PYTHONPATH — prod/109 has no PyYAML)" >&2
  exit 2
fi
if [ ! -e "$ROOT/.git" ]; then
  echo "verify-all: '$ROOT' is not a git checkout (many guards need the index/HEAD)" >&2
  exit 2
fi

LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/verify-all.XXXXXX")" || {
  echo "verify-all: cannot create a log directory under ${TMPDIR:-/tmp}" >&2
  exit 2
}

human() {  # human <milliseconds> -> "1m 23s" or "4.2s"
  awk -v ms="$1" 'BEGIN{s=ms/1000.0; m=int(s/60); r=s-m*60; if (m>0) printf "%dm %.0fs", m, r; else printf "%.1fs", r}'
}

cd "$ROOT" || { echo "verify-all: cannot cd into $ROOT" >&2; exit 2; }

# --- slot-host safety (t_da0c28a0) -------------------------------------------
# Detect a root slot host: its /var/lib/data-lab/slot.json, or a reachable docker
# daemon (root). The checks are written against a checkout and docker STUBS, but
# the real daemon's presence is a hazard: an un-isolated fixture calling
# `docker compose up --force-recreate` can remove a slot container. Pointing
# DOCKER_HOST at a nonexistent socket makes every daemon call fail closed while
# the client-side `docker compose config` resolution still works; fixtures with
# their own DOCKER_CMD/PATH stubs are unaffected.
SLOT_HOST=""
if [ -f /var/lib/data-lab/slot.json ]; then
  SLOT_HOST="/var/lib/data-lab/slot.json present"
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  SLOT_HOST="docker daemon reachable"
fi
SLOT_HOST_NOTE=""
if [ -n "$SLOT_HOST" ]; then
  export DOCKER_HOST="unix:///nonexistent/verify-all.sock"
  SLOT_HOST_NOTE="NOTE  slot host detected ($SLOT_HOST) — docker daemon access is DISABLED for this run (DOCKER_HOST=$DOCKER_HOST); checks run against stubs / the client-side compose resolver only, no slot container is touched"
fi

PASS=0
FAIL=0
SKIP=0
FAILED_NAMES=()
SKIPPED_NAMES=()
START_NS=$(date +%s%N)

printf 'verify-all — %s\n' "$ROOT"
printf '%d checks | logs: %s\n' "${#CHECK_NAMES[@]}" "$LOG_DIR"
if [ -n "$SLOT_HOST_NOTE" ]; then printf '%s\n' "$SLOT_HOST_NOTE"; fi
printf '\n'

idx=0
for name in "${CHECK_NAMES[@]}"; do
  cmd="${CHECK_CMDS[$idx]}"
  idx=$((idx + 1))
  safe="${name//\//_}"
  log="$LOG_DIR/$safe.log"
  t0=$(date +%s%N)
  if bash -c "$cmd" </dev/null >"$log" 2>&1; then rc=0; else rc=$?; fi
  t1=$(date +%s%N)
  ms=$(( (t1 - t0) / 1000000 ))
  secs="$(human "$ms")"
  if detail="$(grep -a -v '^[[:space:]]*$' "$log" | tail -n 1 | cut -c1-100)"; then :; else detail=""; fi
  if [ "$rc" -eq 0 ]; then
    PASS=$((PASS + 1))
    printf 'PASS  %-34s %8s  %s\n' "$name" "$secs" "$detail"
  elif [ "$name" = "column-profile-rules-guard" ] && grep -qF 'REFUSED: no postgres server binaries' "$log"; then
    SKIP=$((SKIP + 1))
    SKIPPED_NAMES+=("$name")
    printf 'SKIP  %-34s %8s  needs a throwaway postgres cluster (server binaries or working docker) — runs on a slot\n' "$name" "$secs"
  else
    FAIL=$((FAIL + 1))
    FAILED_NAMES+=("$name")
    printf 'FAIL  %-34s %8s  %s  (rc=%d)\n' "$name" "$secs" "$detail" "$rc"
    printf '      log: %s\n' "$log"
    if tail_lines="$(grep -a -v '^[[:space:]]*$' "$log" | tail -n 12 | sed 's/^/      | /')"; then :; else tail_lines=""; fi
    if [ -n "$tail_lines" ]; then printf '%s\n' "$tail_lines"; fi
  fi
done

END_NS=$(date +%s%N)
TOTAL_MS=$(( (END_NS - START_NS) / 1000000 ))
TOTAL_HUMAN="$(human "$TOTAL_MS")"
TOTAL_CHECKS=$((PASS + FAIL + SKIP))

printf '\n'
printf 'checks: %d | passed: %d | failed: %d | skipped: %d | elapsed: %s | logs: %s\n' \
  "$TOTAL_CHECKS" "$PASS" "$FAIL" "$SKIP" "$TOTAL_HUMAN" "$LOG_DIR"
if [ "$SKIP" -gt 0 ]; then
  printf 'skipped: %s\n' "${SKIPPED_NAMES[*]}"
fi
if [ "$FAIL" -gt 0 ]; then
  printf 'failed: %s\n' "${FAILED_NAMES[*]}"
  printf 'VERIFY-ALL: FAIL (%d passed, %d failed, %d skipped) in %s\n' \
    "$PASS" "$FAIL" "$SKIP" "$TOTAL_HUMAN"
  exit 1
fi
printf 'VERIFY-ALL: PASS (%d passed, 0 failed, %d skipped) in %s\n' \
  "$PASS" "$SKIP" "$TOTAL_HUMAN"
exit 0
