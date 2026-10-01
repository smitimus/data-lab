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
# usage: bash e2e-testing/test-accepted-sockets.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${1:-$(cd "$HERE/.." && pwd)}"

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
  done < <(find "$root" -name compose.yaml -not -path '*/.git/*' | sort)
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
  done < <(find "$root" -name compose.yaml -not -path '*/.git/*' | sort)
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