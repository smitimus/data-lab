#!/usr/bin/env bash
# Offline test for start.sh's postgres readiness gate + failure policy
# (t_e348e37c). Extracts the SHIPPED functions and drives them against a stub
# `docker`, so this measures the bytes in the file, not a re-typed copy.
#
# Cases:
#   ready-immediately   TCP up + all 3 dbs  -> returns at once, no waiting
#   slow-ready          2 polls before ready -> returns as soon as it is true
#   socket-only-server  TCP never accepts    -> times out and FAILS (the trap:
#                        a socket probe would have passed here)
#   dbs-missing         TCP up, grocery absent -> keeps waiting, then fails
#   one-db-only         TCP up, only postgres -> fails (partial init must not pass)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/../start.sh}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() {
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}

echo "=== start.sh postgres readiness gate"
echo "script: $SCRIPT"

# --- the shipped bytes ------------------------------------------------------
# fail_stack reads CONTINUE_ON_ERROR; wait_for_postgres reads the timeout env.
CONTINUE_ON_ERROR=false
sed -n '/^fail_stack() {/,/^}/p' "$SCRIPT" > "$WORK/fns.sh"
sed -n '/^wait_for_postgres() {/,/^}/p' "$SCRIPT" >> "$WORK/fns.sh"
for want in fail_stack wait_for_postgres; do
  grep -q "^$want() {" "$WORK/fns.sh" \
    && check "$want() is present in $SCRIPT" 0 \
    || { check "$want() is present in $SCRIPT" 1; echo; echo "GATE TESTS: FAIL ($FAILS of $CHECKS)"; exit 1; }
done
# shellcheck disable=SC1090
. "$WORK/fns.sh"

# --- the stubbed postgres ---------------------------------------------------
mkdir -p "$WORK/stub"
cat > "$WORK/stub/docker" <<'EOS'
#!/usr/bin/env bash
# PG_MODE: ready | slow | socket-only | no-dbs | one-db
# Answers the gate's two probes. TCP refusal (rc 2) is the entrypoint's
# socket-only temp server, which is NOT listening on TCP — exactly the state a
# socket-based pg_isready would wrongly call ready.
MODE="${PG_MODE:-ready}"
CNT="$PG_STUB_DIR/$MODE.calls"        # absolute: $MODE is not a directory
case "$*" in
  *pg_isready*)
    n=$(cat "$CNT" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$CNT"
    case "$MODE" in
      ready)      exit 0 ;;
      slow)       [ "$n" -ge 3 ] && exit 0 || exit 2 ;;
      socket-only) exit 2 ;;
    esac ;;
  *"pg_database"*)
    db=$(printf '%s' "$*" | sed "s/.*datname = '\([a-z]*\)'.*/\1/")
    case "$MODE" in
      no-dbs)  [ "$db" = postgres ] && { echo 1; exit 0; }
                echo 0; exit 0 ;;
      one-db)  case "$db" in postgres|airflow) echo 1 ;; *) echo 0 ;; esac; exit 0 ;;
    esac
    case "$db" in postgres|airflow|superset|grocery) echo 1 ;; *) echo 0 ;; esac; exit 0 ;;
esac
exit 0
EOS
chmod +x "$WORK/stub/docker"
export PATH="$WORK/stub:$PATH"
export PG_STUB_DIR="$WORK"          # the stub counts polls in $PG_STUB_DIR

run_gate() {  # run_gate <mode> <timeout_s> -> OUT/RC/ELAPSED
  export PG_MODE="$1"
  : > "$PG_STUB_DIR/$1.calls"       # start each case from poll #1
  local start
  start=$(date +%s)
  # A non-ready postgres is EXPECTED to make the gate exit non-zero (case 3);
  # an assignment would adopt that status and abort under `set -e`.
  if OUT="$(POSTGRES_READY_TIMEOUT_S="$2" wait_for_postgres 2>&1)"; then
    RC=0
  else
    RC=$?
  fi
  ELAPSED=$(( $(date +%s) - start ))
}

# 1. the common path: ready on the first probe, no fixed 30s to sit through
run_gate ready 300
check "ready immediately: returns 0" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
check "ready immediately: does NOT wait out the old 30s sleep (took <10s, was ${ELAPSED}s)" \
  "$([ "$ELAPSED" -lt 10 ] && echo 0 || echo 1)"

# 2. a postgres that needs a couple of polls is waited for, and only as long as
#    it needs
run_gate slow 300
check "slow-ready: returns 0" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
check "slow-ready: reports how long it waited" \
  "$(printf '%s' "$OUT" | grep -qF 'postgres ready after 10s' && echo 0 || echo 1)"

# 3. THE TRAP. The entrypoint's init temp server is socket-only
#    (listen_addresses=''), so it never answers a TCP probe. A gate that used
#    the socket probe AGENTS.md documents would sail through this state and let
#    Airflow start against a database that does not exist yet.
run_gate socket-only 15
check "socket-only init server: FAILS rather than reporting ready" \
  "$([ "$RC" -ne 0 ] && echo 0 || echo 1)"

# 4. TCP up but init SQL has not created the databases yet
run_gate no-dbs 15
check "databases absent: FAILS rather than reporting ready" \
  "$([ "$RC" -ne 0 ] && echo 0 || echo 1)"

# 5. a PARTIAL init (01_databases.sql created some and then failed) must not
#    pass: the gate requires all three, not any
run_gate one-db 15
check "partial init (only postgres+airflow): FAILS" \
  "$([ "$RC" -ne 0 ] && echo 0 || echo 1)"

# 6. the failure policy is shared with start_or_fail, so --continue-on-error
#    counts the gate as a failure and keeps going, exactly as it does for a
#    stack that will not start. Run in a subshell: without the flag fail_stack
#    calls exit, which would take this whole test down with it.
( . "$WORK/fns.sh"; CONTINUE_ON_ERROR=true; FAILURES=0
  fail_stack "postgres readiness" 1 >/dev/null 2>&1
  [ "$FAILURES" = 1 ] )
check "--continue-on-error: a failed gate is counted, not fatal" "$?"
# without the flag fail_stack calls exit, which is the non-zero exit this case
# asserts — so it must not abort the run first under an inherited `set -e`.
if ( . "$WORK/fns.sh"; CONTINUE_ON_ERROR=false; fail_stack "postgres readiness" 1 >/dev/null 2>&1 ); then
  rc=0
else
  rc=$?
fi
check "without the flag: a failed gate exits non-zero (never reports success)" \
  "$([ "$rc" -ne 0 ] && echo 0 || echo 1)"

echo
if [ "$FAILS" = 0 ]; then echo "GATE TESTS: PASS ($CHECKS assertions)"; exit 0
else echo "GATE TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi