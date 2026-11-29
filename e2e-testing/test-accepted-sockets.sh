#!/usr/bin/env bash
# The accepted /var/run/docker.sock set (audit C3, t_e059c85d).
#
# Why this test exists: holding the docker socket is root-equivalent on the host.
# The Aug 2026 audit counted 3 containers with it, from the repo's own
# declarations. The true count was 7 running / 8 resolved, because
# `airflow/compose.yaml` put the mount inside the `&a1` YAML anchor on
# `x-airflow-common` — every airflow service merges that anchor with `<<: *a1`,
# so a mount added for one service silently reached all six. Reading the compose
# text is therefore not enough to answer "who holds the socket": only a resolver
# that expands merge keys can.
#
# This test asks the resolver (docker compose config), not the file, and compares
# the result against the accepted set documented in
# docs/accepted-docker-sockets.md. Two services are accepted, each for a stated
# reason; airflow is not accepted at all.
#
# A red control runs at the end: it re-adds the socket to an airflow service and
# asserts this test FAILS, so a passing run cannot be a vacuous pass.
#
# THE STACK LIST IS THE RECORD, NOT TEST OUTPUT
# ---------------------------------------------
# Both resolvers below walk every compose.yaml in the tree, and several e2e tests
# render throwaway stacks INTO it: test-secret-defaults-slot-aware.sh alone leaves
# nine per variant under the gitignored e2e-testing/logs/ (its post-mortem copy, not
# cleaned up). Those fixtures deliberately mount docker.sock / carry group_add in
# their `clean` and `slot` variants, so an unfiltered walk read ten EXTRA socket
# holders out of test output and the accepted-set check went red on a tree whose
# record is clean (t_7b25545b) — "the audit is blind" turning into "the audit read
# 45 stacks". A directory named `logs` holds output, never a stack, so it is pruned
# in ONE place (compose_files) that both resolvers share, and the scope is asserted
# below so a prune that swallowed a real stack cannot pass.
#
# usage: bash e2e-testing/test-accepted-sockets.sh [path/to/data-lab]
#        bash e2e-testing/test-accepted-sockets.sh [path/to/data-lab] --list-stacks
#          --list-stacks prints the pruned stack list and exits 0 without touching
#          docker. It is how the list is shown to be the record on a bare host,
#          where the resolver checks below still refuse for the documented reason
#          (docker compose config needs a rendered env) — this mode does not.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT=""
LIST_STACKS=0
for arg in "$@"; do
  case "$arg" in
    --list-stacks) LIST_STACKS=1 ;;
    -h|--help) sed -n '/^# usage:/,/^#          (docker compose config/p' "$0"; exit 0 ;;
    -*) echo "test-accepted-sockets: unknown option '$arg'" >&2; exit 2 ;;
    *)  ROOT="$arg" ;;
  esac
done
ROOT="${ROOT:-$(cd "$HERE/.." && pwd)}"
ROOT="$(cd "$ROOT" 2>/dev/null && pwd)" || { echo "test-accepted-sockets: bad tree '$ROOT'" >&2; exit 2; }

# --- the stack list: the RECORD, not test output ---------------------------
# ONE owner for the traversal, consumed by both resolvers below. `logs` is output
# (see the header): pruning it here is the whole isolation fix, and -type f keeps a
# directory named compose.yaml out of `docker compose -f`.
compose_files() {  # compose_files <root>
  find "$1" -name compose.yaml -type f \
    -not -path '*/.git/*' -not -path '*/logs/*' 2>/dev/null | sort
}
stack_list() {  # stack_list <root> -> paths relative to root, one per line
  local root="$1" f
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    printf '%s\n' "${f#"$root"/}"
  done < <(compose_files "$root")
}

if [ "$LIST_STACKS" = 1 ]; then
  echo "=== stack list (the record; logs/ pruned) ==="
  echo "root: $ROOT"
  echo "stack count: $(stack_list "$ROOT" | grep -c . || true)"
  stack_list "$ROOT"
  exit 0
fi

# Accepted "<compose file>|<service>" pairs. Keep in lockstep with
# docs/accepted-docker-sockets.md — that table is the human-readable rationale.
ACCEPTED="dockhand/compose.yaml|dockhand
homepage/compose.yaml|homepage"

FAILS=0
CHECKS=0
check() {  # check <label> <rc: 0 = ok>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}

echo "=== accepted docker.sock mounts (audit C3, t_e059c85d)"
echo "root: $ROOT"

# --- 0. the resolver must exist -------------------------------------------
# Skill pitfall #7: a tool that fails quietly makes "no matches" indistinguishable
# from "clean". Prove the resolver works before trusting a negative from it.
if ! command -v docker >/dev/null 2>&1; then
  echo "  BAD  docker CLI not found — cannot resolve compose files (refusing to report PASS)"
  exit 2
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "  BAD  'docker compose' unavailable — cannot resolve merge keys (refusing to report PASS)"
  exit 2
fi
echo "  ok   resolver available: $(docker compose version 2>/dev/null | head -1)"

# --- 0b. the stack list is the record --------------------------------------
# The prune is the whole isolation fix, so a prune that swallowed a real stack must
# not pass. Two tripwires: every top-level stack directory on disk must appear in
# the list (test output is never one), and nothing under logs/ may appear in it.
# The fixture variants look like real stacks by design, which is exactly why the
# count — not the shape of a path — is what tells a correct prune from a wide one.
STACK_RELS="$(stack_list "$ROOT")"
STACK_COUNT="$(printf '%s\n' "$STACK_RELS" | grep -c . || true)"
echo "  stack list: ${STACK_COUNT:-0} compose.yaml under $ROOT (logs/ pruned as output)"
MISSING_STACKS=""
while IFS= read -r rel; do
  [ -n "$rel" ] || continue
  grep -qxF "$rel" <<< "$STACK_RELS" || MISSING_STACKS="${MISSING_STACKS} ${rel}"
done < <(cd "$ROOT" && ls -d */compose.yaml 2>/dev/null | sort)
if [ "${STACK_COUNT:-0}" = 0 ]; then
  check "the stack list sees every stack on disk (0 scanned — no top-level stacks under $ROOT)" 1
elif [ -n "$MISSING_STACKS" ]; then
  check "the stack list sees every stack on disk (${STACK_COUNT} scanned)" 1
  echo "       swallowed:${MISSING_STACKS}"
else
  check "the stack list sees every stack on disk (${STACK_COUNT} scanned)" 0
fi
LOGS_HITS="$(printf '%s\n' "$STACK_RELS" | grep -cE '(^|/)logs/' || true)"
check "the stack list carries no test output (nothing under logs/)" \
  "$([ "${LOGS_HITS:-0}" = 0 ] && echo 0 || echo 1)"

# --- 1. every resolved service is either accepted, or holds no socket -------
# Runs on a temp copy so nothing in the tree is written, and so the red control
# below cannot leave a mutated compose file behind.
WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

# Resolve each stack's socket-holding services as "<relfile>|<service>" lines.
# Only the RESOLVED model is consulted: `docker compose config` expands the
# `x-airflow-common` / `<<: *a1` merge exactly as the daemon would, which is the
# whole point — grepping the file would have missed 6 of the 8 holders.
# --format json keeps parsing independent of PyYAML (absent on a stock slot).
stack_sockets() {  # stack_sockets <root>
  local root="$1"
  local f json svc rel
  while IFS= read -r f; do
    [ -f "$f" ] || continue
    json="$(docker compose -f "$f" config --format json 2>/dev/null)" || continue
    rel="${f#"$root"/}"
    while IFS= read -r svc; do
      [ -n "$svc" ] && printf '%s|%s\n' "$rel" "$svc"
    done < <(printf '%s' "$json" | python3 -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception: sys.exit(0)
for svc,body in (d.get("services") or {}).items():
    vols=[v for v in (body.get("volumes") or []) if "docker.sock" in (v.get("source") or "")]
    if vols or body.get("group_add"): print(svc)
')
  done < <(compose_files "$root")
}

# Same resolution, narrowed to group_add-only holders. Needed separately because
# a group_add can hand a container docker-group access with no socket mount in
# that service's own volumes — the privilege can arrive via an inherited anchor.
stack_sockets_groupadd() {  # stack_sockets_groupadd <root>
  local root="$1"
  local f json svc rel
  while IFS= read -r f; do
    [ -f "$f" ] || continue
    json="$(docker compose -f "$f" config --format json 2>/dev/null)" || continue
    rel="${f#"$root"/}"
    while IFS= read -r svc; do
      [ -n "$svc" ] && printf '%s|%s\n' "$rel" "$svc"
    done < <(printf '%s' "$json" | python3 -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception: sys.exit(0)
for svc,body in (d.get("services") or {}).items():
    if body.get("group_add"): print(svc)
')
  done < <(compose_files "$root")
}

ACTUAL="$(stack_sockets "$ROOT")"

echo
echo "--- resolved socket holders ---"
if [ -z "$ACTUAL" ]; then
  echo "  (none)"
else
  printf '%s\n' "$ACTUAL" | sed 's/^/  /'
fi
echo

# --- 2. the resolved set equals the accepted set ---------------------------
# Exact match both ways: an unapproved mount fails, and so does an accepted
# service quietly losing its socket (that means its stated reason went stale and
# the doc must be revisited).
if [ "$ACTUAL" = "$ACCEPTED" ]; then
  check "resolved set == accepted set ($(printf '%s\n' "$ACTUAL" | wc -l | tr -d ' ') services)" 0
else
  check "resolved set == accepted set" 1
  echo "       expected:"
  printf '%s\n' "$ACCEPTED" | sed 's/^/         /'
  echo "       actual:"
  if [ -n "$ACTUAL" ]; then printf '%s\n' "$ACTUAL" | sed 's/^/         /'; else echo "         (none)"; fi
fi

# --- 3. no group_add smuggles the capability back --------------------------
# group_add with the docker GID is the same privilege by another name. This is
# already folded into the resolved set above, but it is called out separately
# because it is the *other* way to get at the socket, and because the two accepted
# services must not acquire it by accident. Checked on the resolved model too —
# grepping for the literal would match the comments documenting its removal.
GA="$(stack_sockets_groupadd "$ROOT")"
if [ -z "$GA" ]; then
  check "no compose declares group_add" 0
else
  check "no compose declares group_add" 1
  printf '%s\n' "$GA" | sed 's/^/         /'
fi

# --- 4. red control: the guard must actually fail --------------------------
# Re-add the socket to one airflow service in a COPY of the tree and assert this
# logic rejects it. Without this, a pass proves nothing (t_35b04ad9 shape).
echo
echo "--- red control (re-add socket to airflow-scheduler in a copy) ---"
cp -r "$ROOT" "$WORK/tree" 2>/dev/null
RC_TARGET="$WORK/tree/airflow/compose.yaml"
if [ -f "$RC_TARGET" ]; then
  python3 - "$RC_TARGET" <<'PY'
import re,sys
p=sys.argv[1]
s=open(p).read()
s=s.replace("  airflow-scheduler:\n    <<: *a1\n",
            "  airflow-scheduler:\n    <<: *a1\n    volumes:\n      - /var/run/docker.sock:/var/run/docker.sock\n",1)
open(p,"w").write(s)
PY
  RC_ACTUAL="$(stack_sockets "$WORK/tree")"
  if printf '%s\n' "$RC_ACTUAL" | grep -q 'airflow/compose.yaml|airflow-scheduler'; then
    # Resolver picked the mount up — now assert the accepted-set comparison rejects it.
    if [ "$RC_ACTUAL" = "$ACCEPTED" ]; then
      check "red control is REJECTED by the accepted-set check" 1
    else
      check "red control is REJECTED by the accepted-set check" 0
    fi
    echo "       (resolver saw the re-added mount AND the set comparison rejected it)"
  else
    check "red control reaches the resolver" 1
    echo "       resolver did not see the re-added mount — the guard is blind to anchors/volumes"
  fi
else
  echo "  --   skipped (no airflow/compose.yaml in the tree)"
fi

# --- summary ---------------------------------------------------------------
echo
echo "checks: $CHECKS   failures: $FAILS"
if [ "$FAILS" -eq 0 ]; then
  echo "PASS — socket holders match docs/accepted-docker-sockets.md"
  exit 0
fi
echo "FAIL — see docs/accepted-docker-sockets.md; update it if a change is intentional"
exit 1