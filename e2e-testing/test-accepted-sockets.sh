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
# `_backups` is the same class, one step further from the repo (t_74d74b1f): a
# credential rotation copies the stack aside on the SLOT
# (`_backups/cred-rotation-<tag>/compose.yaml`), it is untracked output rather than
# the record, and a bare checkout cannot even see it — so on a slot the walk read 10
# stacks against a recorded 9. Harmless while the copy resolves clean, which is
# exactly why it is latent: an airflow copy taken before audit C3 removed the socket
# would audit RED on a mount that is not running anywhere, and `--list-stacks` could
# no longer be diffed clean-slot vs contaminated-slot. OUTPUT_DIRS is the one list of
# directories that are output; both the prune and the assertion below read it. What
# the prune drops is PRINTED (named, not counted) — an exclusion you cannot see is
# how a scan comes to read the wrong set in silence.
#
# A RESOLVER THAT SKIPS A STACK IS NOT A PASS
# -------------------------------------------
# Seven stacks in the list guard a variable with `:?`, so `docker compose config`
# cannot interpolate them on a checkout with no rendered `_conf/`: airflow needs
# POSTGRES_PASSWORD / S3_ACCESS_KEY / S3_SECRET_KEY / AIRFLOW_WWW_USER_PASSWORD /
# SUPERSET_ADMIN_PASSWORD, objectstore S3_ACCESS_KEY / S3_SECRET_KEY,
# cloudbeaver CB_ADMIN_NAME / CB_ADMIN_PASSWORD, superset
# SUPERSET_ADMIN_PASSWORD, verisim-grocery VERISIM_POSTGRES_USER /
# VERISIM_POSTGRES_PASSWORD, dbt-docs POSTGRES_PASSWORD (t_bca11a62 — its
# profile used to fall back to the published literal instead) and marmot
# MARMOT_DB_PASSWORD / MARMOT_ENCRYPTION_KEY. Until t_be4787ed
# the resolver below dropped
# each of them with `|| continue`, so the accepted-set comparison ran on 7 of 9
# stacks and printed `ok` — a truncated set reported as a complete one. Two fixes,
# both enforced below: every `:?` variable in INTERP_VARS is filled with a
# non-credential placeholder when (and only when) it is unset, and resolution is
# strict — every stack in the list must resolve or the run refuses with exit 2,
# naming what it could not read.
#
# usage: bash e2e-testing/test-accepted-sockets.sh [path/to/data-lab]
#        bash e2e-testing/test-accepted-sockets.sh [path/to/data-lab] --list-stacks
#          --list-stacks prints the pruned stack list, the count, and every file the
#          prune dropped (named, so 10-vs-9 is answered by the output), and exits 0
#          without touching docker — the cheap way to diff a clean tree against a
#          contaminated one, and it works where the docker CLI is absent. The
#          resolver checks below need the docker CLI but NOT a running daemon, and
#          they supply the placeholders above, so a bare checkout resolves every
#          stack.
#          (docker compose config is never needed by --list-stacks.)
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
# ONE owner for the traversal, consumed by the socket pass and the group_add pass
# below. OUTPUT_DIRS holds output — a rendered stack or a post-mortem copy (`logs`),
# a slot's credentials backup (`_backups`) — and is the ONLY place the prune is
# declared; compose_files and the assertion below both read it, so a new output
# directory is one word here. -type f keeps a directory named compose.yaml out of
# `docker compose -f`.
OUTPUT_DIRS=(logs _backups)
_output_re() {  # _output_re -> logs|_backups, for grep -E
  local re
  re="$(printf '%s|' "${OUTPUT_DIRS[@]}")"
  printf '%s\n' "${re%|}"
}
compose_files() {  # compose_files <root> -> the RECORD only, output dirs pruned
  local root="$1" d prune=()
  for d in "${OUTPUT_DIRS[@]}"; do prune+=(-not -path "*/$d/*"); done
  find "$root" -name compose.yaml -type f -not -path '*/.git/*' "${prune[@]}" 2>/dev/null | sort
}
stack_list() {  # stack_list <root> -> paths relative to root, one per line
  local root="$1" f
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    printf '%s\n' "${f#"$root"/}"
  done < <(compose_files "$root")
}
pruned_files() {  # pruned_files <root> -> compose.yaml on disk that compose_files dropped
  local root="$1" f rel listed
  listed="$(stack_list "$root")"
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    rel="${f#"$root"/}"
    grep -qxF "$rel" <<< "$listed" || printf '%s\n' "$rel"
  done < <(find "$root" -name compose.yaml -type f -not -path '*/.git/*' 2>/dev/null | sort)
}
if [ "$LIST_STACKS" = 1 ]; then
  echo "=== stack list (the record; output dirs pruned: ${OUTPUT_DIRS[*]}) ==="
  echo "root: $ROOT"
  echo "stack count: $(stack_list "$ROOT" | grep -c . || true)"
  stack_list "$ROOT"
  echo ""
  LIST_PRUNED="$(pruned_files "$ROOT")"
  echo "excluded as output, not a stack: $(printf '%s\n' "$LIST_PRUNED" | grep -c . || true) compose.yaml"
  printf '%s\n' "$LIST_PRUNED" | grep . | sed 's/^/  /'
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
# not pass. Three tripwires, all on the ONE OUTPUT_DIRS list: every top-level stack
# directory on disk must appear in the list (test output is never one); nothing under
# an output directory may appear in it; and every file the prune dropped must BE
# under an output directory — a walk that lost a stack to some other filter is a wide
# prune however plausible the count looks. The fixture variants look like real stacks
# by design, which is exactly why the count — not the shape of a path — tells a
# correct prune from a wide one. What was dropped is named below, so a slot's 10-vs-9
# is answered by the output instead of by `find` after the fact (t_74d74b1f).
OUTPUT_RE="$(_output_re)"
STACK_RELS="$(stack_list "$ROOT")"
STACK_COUNT="$(printf '%s\n' "$STACK_RELS" | grep -c . || true)"
PRUNED_RELS="$(pruned_files "$ROOT")"
PRUNED_COUNT="$(printf '%s\n' "$PRUNED_RELS" | grep -c . || true)"
echo "  stack list: ${STACK_COUNT:-0} compose.yaml under $ROOT (output pruned: ${OUTPUT_DIRS[*]})"
if [ "${PRUNED_COUNT:-0}" = 0 ]; then
  echo "  excluded as output, not a stack: 0 compose.yaml (nothing under ${OUTPUT_DIRS[*]})"
else
  echo "  excluded as output, not a stack: ${PRUNED_COUNT} compose.yaml"
  printf '%s\n' "$PRUNED_RELS" | sed 's/^/    /'
fi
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
OUTPUT_HITS="$(printf '%s\n' "$STACK_RELS" | grep -cE "(^|/)(${OUTPUT_RE})/" || true)"
STRAY_PRUNED="$(printf '%s\n' "$PRUNED_RELS" | grep -vE "(^|/)(${OUTPUT_RE})/" | grep -c . || true)"
if [ "${OUTPUT_HITS:-0}" = 0 ] && [ "${STRAY_PRUNED:-0}" = 0 ]; then
  check "the stack list is the record (nothing under ${OUTPUT_DIRS[*]}; ${PRUNED_COUNT:-0} excluded file(s) all output)" 0
else
  check "the stack list is the record (nothing under ${OUTPUT_DIRS[*]})" 1
  [ "${OUTPUT_HITS:-0}" = 0 ] || printf '%s\n' "$STACK_RELS" | grep -E "(^|/)(${OUTPUT_RE})/" | sed 's/^/       in the list: /'
  [ "${STRAY_PRUNED:-0}" = 0 ] || printf '%s\n' "$PRUNED_RELS" | grep -vE "(^|/)(${OUTPUT_RE})/" | sed 's/^/       dropped but not output: /'
fi

# --- 0c. interpolation values for the resolver -----------------------------
# The audit asks WHICH services resolve to a socket, not what the credentials are,
# so a placeholder is enough to get `docker compose config` past a `:?` guard. Fill
# ONLY variables that are unset in this shell, so a caller that exports a real value
# is untouched. A variable that exists only in a stack's gitignored `.env` is masked
# by the placeholder — harmless here, because only `volumes` and `group_add` are
# judged and neither is derived from a credential. The placeholder is deliberately
# not credential-shaped: nothing here is, or came from, a real secret.
# t_8bfb10c8 added the four service console/source keys to the ``:?`` set, so they
# belong here too: without a value the airflow/superset/verisim stacks do not
# resolve at all, and a resolver that cannot read a stack must not be mistaken
# for one with no socket (t_be4787ed). marmot/compose.yaml (d025fbc) guards
# MARMOT_DB_PASSWORD and MARMOT_ENCRYPTION_KEY with `:?`; without them the stack
# does not resolve at all (t_09ea3f26).
INTERP_VALUE="socket-audit-interpolation-only"
INTERP_VARS="POSTGRES_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY CB_ADMIN_NAME CB_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD VERISIM_POSTGRES_USER VERISIM_POSTGRES_PASSWORD MARMOT_DB_PASSWORD MARMOT_ENCRYPTION_KEY"
INTERP_FILLED=""
for _v in $INTERP_VARS; do
  if [ -z "${!_v:-}" ]; then
    declare -gx "$_v=$INTERP_VALUE"
    INTERP_FILLED="${INTERP_FILLED} ${_v}"
  fi
done
unset _v
if [ -n "$INTERP_FILLED" ]; then
  check "resolver interpolation env: filled unset placeholders (${INTERP_FILLED# })" 0
else
  check "resolver interpolation env: every :? variable already set (0 filled)" 0
fi

# --- 1. every resolved service is either accepted, or holds no socket -------
# Runs on a temp copy so nothing in the tree is written, and so the red control
# below cannot leave a mutated compose file behind.
WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

# Resolve one stack list into "<relfile>|<service>" lines for the requested mode.
# Only the RESOLVED model is consulted: `docker compose config` expands the
# `x-airflow-common` / `<<: *a1` merge exactly as the daemon would, which is the
# whole point — grepping the file would have missed 6 of the 8 holders.
# --format json keeps parsing independent of PyYAML (absent on a stock slot).
#
# STRICT: a stack the resolver cannot read is written to stderr and makes the
# function return 1. The old `|| continue` turned an unresolvable stack into
# "no sockets here" and the accepted-set comparison then ran on a subset and
# called it complete (t_be4787ed). Callers refuse on a non-zero return.
RESOLVE_PY='
import json,sys
mode=sys.argv[1] if len(sys.argv)>1 else "socket"
try:
    d=json.load(sys.stdin)
except Exception as exc:
    print("PARSE-ERROR %s" % exc, file=sys.stderr)
    sys.exit(3)
for svc,body in (d.get("services") or {}).items():
    vols=[v for v in (body.get("volumes") or []) if "docker.sock" in (v.get("source") or "")]
    if mode=="groupadd":
        if body.get("group_add"): print(svc)
    elif vols or body.get("group_add"):
        print(svc)
'
resolve_stack() {  # resolve_stack <root> <socket|groupadd>
  local root="$1" mode="$2"
  local f json rel holders unresolved=0
  while IFS= read -r f; do
    [ -n "$f" ] && [ -f "$f" ] || continue
    rel="${f#"$root"/}"
    if ! json="$(docker compose -f "$f" config --format json 2>"$WORK/resolve.err")"; then
      unresolved=$((unresolved + 1))
      printf '  unresolved stack: %s\n' "$rel" >&2
      grep -v 'level=warning' "$WORK/resolve.err" 2>/dev/null | sed -n '1,2p' | sed 's/^/    /' >&2
      continue
    fi
    if ! holders="$(printf '%s' "$json" | python3 -c "$RESOLVE_PY" "$mode" 2>&1)"; then
      unresolved=$((unresolved + 1))
      printf '  unresolved stack: %s (resolved model did not parse)\n' "$rel" >&2
      printf '%s\n' "$holders" | sed 's/^/    /' >&2
      continue
    fi
    while IFS= read -r svc; do
      [ -n "$svc" ] && printf '%s|%s\n' "$rel" "$svc"
    done <<< "$holders"
  done < <(compose_files "$root")
  [ "$unresolved" -eq 0 ]
}

# Print the refusal and exit 2: comparing a truncated stack set against the
# accepted set is the failure this guard exists to prevent, so it is not a
# failure count — the run is void.
refuse_truncated() {  # refuse_truncated <log> <what>
  local log="$1" what="$2" names n resolved
  names="$(sed -n 's/^  unresolved stack: //p' "$log" | sed 's/ (resolved model did not parse)$//' | tr '\n' ' ')"
  n="$(sed -n 's/^  unresolved stack: //p' "$log" | grep -c . || true)"
  n="${n:-0}"
  resolved=$((STACK_COUNT - n))
  check "every stack in the list resolved ($resolved of $STACK_COUNT)" 1
  sed 's/^/       /' "$log"
  echo
  echo "checks: $CHECKS   failures: $FAILS"
  echo "REFUSING (exit 2): $what could not be resolved — ${names% }"
  echo "  a stack the resolver skips is compared as if it held nothing, which is how"
  echo "  a truncated set reported ok on 7 of 9 stacks (t_be4787ed). Fix the"
  echo "  interpolation env above rather than letting this pass."
  exit 2
}

RESOLVE_LOG="$WORK/resolve.log"
ACTUAL="$(resolve_stack "$ROOT" socket 2>"$RESOLVE_LOG")"
RESOLVE_RC=$?
if [ "$RESOLVE_RC" -ne 0 ]; then
  refuse_truncated "$RESOLVE_LOG" "this tree's stacks"
fi
check "every stack in the list resolved ($STACK_COUNT of $STACK_COUNT)" 0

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
GA_LOG="$WORK/resolve-ga.log"
GA="$(resolve_stack "$ROOT" groupadd 2>"$GA_LOG")"
GA_RC=$?
if [ "$GA_RC" -ne 0 ]; then
  refuse_truncated "$GA_LOG" "this tree's stacks (group_add pass)"
fi
if [ -z "$GA" ]; then
  check "no compose declares group_add" 0
else
  check "no compose declares group_add" 1
  printf '%s\n' "$GA" | sed 's/^/         /'
fi

# --- 4. red control: the guard must actually fail --------------------------
# Re-add the socket to one airflow service in a COPY of the tree and assert this
# logic rejects it. Without this, a pass proves nothing (t_35b04ad9 shape).
#
# The mutation is VERIFIED before the control is judged (repo rule, t_be4787ed): a
# replace() that no longer matches the file leaves the copy untouched, the resolver
# correctly reports no socket, and an unchecked control reports "the guard is blind"
# when in fact nothing was ever mutated. Assert the injected line is in the copy,
# is absent from the original, and that the diff is exactly two added lines.
echo
echo "--- red control (re-add socket to airflow-scheduler in a copy) ---"
RC_SRC="$ROOT/airflow/compose.yaml"
# The copy carries only the STACK FILES the resolver reads, at their relative
# paths — one owner, `compose_files`, so the copy mirrors the list. Copying the
# whole tree (as this did before t_be4787ed) walks a slot's rendered `_conf/`,
# volumes and `.git` — ~4 GB on test/107 — and drops live secrets into /tmp for a
# control that only needs the compose declarations. `docker compose config` never
# touches the daemon and never needs a build context to exist.
RC_TREE="$WORK/tree"
RC_COPIED=0
while IFS= read -r f; do
  [ -n "$f" ] || continue
  RC_REL="${f#"$ROOT"/}"
  mkdir -p "$RC_TREE/$(dirname "$RC_REL")" || continue
  if cp "$f" "$RC_TREE/$RC_REL" 2>/dev/null; then RC_COPIED=$((RC_COPIED + 1)); fi
done < <(compose_files "$ROOT")
RC_TARGET="$RC_TREE/airflow/compose.yaml"
RC_INJECT='      - /var/run/docker.sock:/var/run/docker.sock'
if [ "$RC_COPIED" != "$STACK_COUNT" ]; then
  check "red control: the copy mirrors the stack list ($RC_COPIED of $STACK_COUNT)" 1
  echo "       a copy that lost a stack cannot be a controlled experiment"
elif [ ! -f "$RC_TARGET" ]; then
  echo "  --   skipped (no airflow/compose.yaml in the tree)"
elif [ ! -f "$RC_SRC" ]; then
  check "red control: the mutation landed in the copy" 1
  echo "       original airflow/compose.yaml unreadable — refusing to judge an unmade mutation"
else
  python3 - "$RC_TARGET" <<'PY'
import re,sys
p=sys.argv[1]
s=open(p).read()
s=s.replace("  airflow-scheduler:\n    <<: *a1\n",
            "  airflow-scheduler:\n    <<: *a1\n    volumes:\n      - /var/run/docker.sock:/var/run/docker.sock\n",1)
open(p,"w").write(s)
PY
  RC_ADDED="$(diff "$RC_SRC" "$RC_TARGET" | grep -c '^> ' || true)"
  RC_REMOVED="$(diff "$RC_SRC" "$RC_TARGET" | grep -c '^< ' || true)"
  RC_ADDED="${RC_ADDED:-0}"
  RC_REMOVED="${RC_REMOVED:-0}"
  if ! grep -qxF "$RC_INJECT" "$RC_TARGET"; then
    check "red control: the mutation landed in the copy" 1
    echo "       inject line absent — the copy carries no re-added socket, so a"
    echo "       'resolver did not see it' verdict would be a broken control, not a caught mutant"
  elif grep -qxF "$RC_INJECT" "$RC_SRC"; then
    check "red control: the mutation landed in the copy" 1
    echo "       the original already mounts the socket — the copy is not a controlled experiment"
  elif [ "$RC_ADDED" != 2 ] || [ "$RC_REMOVED" != 0 ]; then
    check "red control: the mutation landed in the copy" 1
    echo "       expected exactly 2 added / 0 removed lines, got ${RC_ADDED}/${RC_REMOVED}"
  else
    check "red control: the mutation landed in the copy (2 added, 0 removed)" 0
    RC_LOG="$WORK/rc-resolve.log"
    RC_ACTUAL="$(resolve_stack "$WORK/tree" socket 2>"$RC_LOG")"
    RC_RESOLVE_RC=$?
    if [ "$RC_RESOLVE_RC" -ne 0 ]; then
      check "red control: the copy's stacks resolve" 1
      sed 's/^/       /' "$RC_LOG"
      echo "       a control whose resolver cannot read the mutated stack proves nothing"
    elif grep -q 'airflow/compose.yaml|airflow-scheduler' <<< "$RC_ACTUAL"; then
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
  fi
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