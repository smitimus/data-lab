#!/usr/bin/env bash
# Offline tests for verisim-reset-cycle.sh (t_48de0c91).
#
# The script is destructive: it wipes the verisim source's generated data and drops
# every raw_* schema in the EDW. A bug in its guard logic is therefore not a failed
# test, it is a destroyed platform. So these cases stub the two things that touch
# data — `docker` and the reset client — and assert the CONTROL FLOW, which is the
# part that decides whether the destructive phases run at all.
#
# What is proved here:
#   1. an image without the reset route refuses at phase 0 and NEVER reaches
#      quiesce/reset/drop (exit 3, and the destructive helpers are never called)
#   2. --probe stops after phase 0 even when the image IS capable
#   3. a load in flight stops the cycle at phase 1 — before the reset
#   4. bad usage is exit 2
#
# What is deliberately NOT proved here: that a reset actually wipes data, and that
# the rebuild reconciles. Those need a real slot and are the cycle's own phases.
#
# usage: bash test-verisim-reset-cycle.sh [path/to/verisim-reset-cycle.sh]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/verisim-reset-cycle.sh}"
STUB="$HERE/stub-reset"
LOGS="$HERE/logs-reset"
rm -rf "$STUB" "$LOGS"; mkdir -p "$STUB" "$LOGS"

FAILS=0
CHECKS=0
check() {  # check <label> <condition-result>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}

# --- the docker stub -------------------------------------------------------
# Records every destructive call it is asked to make into $STUB/calls.log, so a
# case can assert not just the exit code but that the wipe never happened.
cat > "$STUB/docker" <<'EOS'
#!/usr/bin/env bash
echo "$*" >> "${STUB_LOG:-/dev/null}"
case "$1" in
  cp)  # the reset client staging step: succeed
    exit 0 ;;
  exec)
    case "$*" in
      # airflow metadata db read: inflight row when RESET_TEST_MODE=inflight
      *dag_run*)
        case "${RESET_TEST_MODE:-capable}" in
          inflight) printf '%s\n' "grocery_ingest_api manual_resetcycle_123 running" "" ; exit 0 ;;
          nodb)     echo "psql: could not connect" >&2; exit 2 ;;
          *)        printf '%s\n' "" ; exit 0 ;;
        esac ;;
      # the reset client itself. "nocap" is the ONLY mode that means "this image
      # is too old" — every other mode drives a capable image, so the later
      # phases are actually reached (that is what cases 3 and 4 need).
      # The reset client is invoked as `python /tmp/verisim_reset.py --reset …`. The
  # assertion is on THAT exact form: a bare "verisim_reset.py" would also match the
  # --probe call in phase 0, which always runs and is harmless.
  *verisim_reset.py*)
    case "${RESET_TEST_MODE:-capable}" in
      nocap) exit 3 ;;   # probe says HTTP 404
      # "resetfail": the route is served (probe passes) but the destructive call does
      # not take — the case that must stop the cycle before phase 3.
      resetfail) case "$*" in *--probe*) exit 0 ;; *) exit 4 ;; esac ;;
      *)     exit 0 ;;   # probe says the route is served
    esac ;;
      *psql*) exit 0 ;;
    esac ;;
esac
exit 0
EOS
chmod +x "$STUB/docker"

run_case() {  # run_case <name> <mode> <want_exit> <expect_substr> <forbid_substr>
  local name=$1 mode=$2 want=$3 expect=$4 forbid=$5 out rc
  local calls="$LOGS/$name.calls"
  : > "$calls"
  echo
  echo "=========== case: $name (RESET_TEST_MODE=$mode, expecting exit $want)"
  # Cases 1/2/3 assert a REFUSAL (exit 3 / 5 / 1); an assignment would adopt the
  # substitution's status and abort the run under an inherited `set -e`.
  if out=$(RESET_TEST_MODE="$mode" PATH="$STUB:$PATH" LOG_DIR="$LOGS/$name" \
        STUB_LOG="$calls" timeout 120 bash "$SCRIPT" "$6" 2>&1); then
    rc=0
  else
    rc=$?
  fi
  echo "$out" | grep -vE '^\s*$' | tail -14 | sed 's/^/    | /'
  echo "  --- exit=$rc"
  rc_ok=1
  if [ "$want" = "not0" ]; then
    [ "$rc" != 0 ] && rc_ok=0 || true
  else
    [ "$rc" = "$want" ] && rc_ok=0 || true
  fi
  check "exit code = $want" "$rc_ok"
  [ -n "$expect" ] && { printf '%s' "$out" | grep -qF "$expect"; check "output contains '$expect'" $?; }
  if [ -n "$forbid" ]; then
    if printf '%s' "$out" | grep -qF "$forbid"; then check "output must NOT contain '$forbid'" 1
    else check "output must NOT contain '$forbid'" 0; fi
  fi
}

# 1. THE load-bearing case: an image without the route must refuse at phase 0 and
#    must not run ANY destructive phase.
echo
echo "=========== case: incapable-image (destructive phases must not run)"
: > "$LOGS/nocap.calls"
if out=$(RESET_TEST_MODE=nocap PATH="$STUB:$PATH" LOG_DIR="$LOGS/nocap" \
      STUB_LOG="$LOGS/nocap.calls" timeout 120 bash "$SCRIPT" 2>&1); then rc=0; else rc=$?; fi
echo "$out" | grep -vE '^\s*$' | tail -10 | sed 's/^/    | /'
echo "  --- exit=$rc"
# a bare `[` here would abort the run under `set -e` before the check counts it
check "exit code = 3 (not capable)" "$([ "$rc" = 3 ] && echo 0 || echo 1)"
printf '%s' "$out" | grep -qF "NOT CAPABLE"; check "reports NOT CAPABLE" $?
if grep -qE "generator/reset\?|drop schema|raw_before_reset" "$LOGS/nocap.calls"; then
  echo "  BAD  destructive call was made:"; sed 's/^/        /' "$LOGS/nocap.calls"; check "no destructive call" 1
else check "no destructive call was made (nothing to undo)" 0; fi

# 2. --probe on a capable image stops after phase 0.
run_case "probe-only" capable 0 "probe only, nothing was changed" "Phase 2" "--probe"

# 3. A load in flight stops the cycle BEFORE the reset. (On a capable image the
#    cycle proceeds past phase 1 and the stub absorbs phases 2-6, so the assertion
#    is on the phase-1 failure line and the absence of a reset call.)
echo
echo "=========== case: load-in-flight (must fail before the reset)"
: > "$LOGS/inflight.calls"
if out=$(RESET_TEST_MODE=inflight PATH="$STUB:$PATH" LOG_DIR="$LOGS/inflight" \
      STUB_LOG="$LOGS/inflight.calls" timeout 120 bash "$SCRIPT" 2>&1); then rc=0; else rc=$?; fi
echo "$out" | grep -vE '^\s*$' | tail -12 | sed 's/^/    | /'
echo "  --- exit=$rc"
check "exit code = 5 (refused, distinct from a FAIL verdict)" "$([ "$rc" = 5 ] && echo 0 || echo 1)"
printf '%s' "$out" | grep -qF "a pipeline run is in flight"; check "names the in-flight run as the reason" $?
printf '%s' "$out" | grep -qF "REFUSED"; check "exits as a REFUSAL, not a verdict" $?
# The load-bearing assertion: the cycle must have STOPPED. `--reset` never appears
# in a docker call (phase 0's `--probe` is the only client call that may happen).
if grep -q -- "--reset" "$LOGS/inflight.calls"; then
  echo "  BAD  the reset ran despite the in-flight load:"; sed 's/^/        /' "$LOGS/inflight.calls"; check "the reset did NOT run" 1
else check "the reset did NOT run (cycle stopped at phase 1)" 0; fi
# And no raw schema was dropped either.
if grep -q "drop schema" "$LOGS/inflight.calls"; then
  check "no raw schema was dropped" 1
else check "no raw schema was dropped" 0; fi

# 4. Usage guard.
run_case "bad-usage" capable 2 "unknown arg" "" "--bogus"

# 5. A reset that does NOT take stops the cycle before the raw layer is dropped.
#    Phases 3-5 rebuild from whatever the source holds, so continuing here would let
#    every reconcile assert certify the dataset that was already there — the false
#    assurance lib/verisim_reset.py's docstring exists to prevent. Found by running the
#    cycle against a populated slot (t_bd653ceb, 2026-11-22): a transport timeout on the
#    synchronous wipe was recorded as a phase-2 FAIL and the run went on to drop raw
#    while the source's DELETE transaction was still open.
echo
echo "=========== case: reset-failed (must not drop raw, must not rebuild)"
: > "$LOGS/resetfail.calls"
if out=$(RESET_TEST_MODE=resetfail PATH="$STUB:$PATH" LOG_DIR="$LOGS/resetfail" \
      STUB_LOG="$LOGS/resetfail.calls" timeout 120 bash "$SCRIPT" 2>&1); then rc=0; else rc=$?; fi
echo "$out" | grep -vE '^\s*$' | tail -12 | sed 's/^/    | /'
echo "  --- exit=$rc"
check "exit code = 1 (phase failed)" "$([ "$rc" = 1 ] && echo 0 || echo 1)"
printf '%s' "$out" | grep -qF "the reset did not take"; check "names the reset as the reason" $?
if printf '%s' "$out" | grep -qF "Phase 3"; then check "stopped before phase 3 (no raw drop)" 1
else check "stopped before phase 3 (no raw drop)" 0; fi
if grep -q "drop schema" "$LOGS/resetfail.calls"; then
  echo "  BAD  the raw layer was dropped despite a failed reset:"
  sed 's/^/        /' "$LOGS/resetfail.calls"; check "no raw schema was dropped" 1
else check "no raw schema was dropped" 0; fi
# And the rebuild was never triggered. The trigger is `airflow dags trigger` (CLI),
# not a REST POST: the REST path needs a credential the write-path redactor mangles.
if grep -qE "dags trigger" "$LOGS/resetfail.calls"; then
  check "the rebuild was not triggered" 1
else check "the rebuild was not triggered" 0; fi

echo
if [ "$FAILS" = 0 ]; then echo "RESET-CYCLE TESTS: PASS (5 cases, $CHECKS assertions)"; exit 0
else echo "RESET-CYCLE TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
