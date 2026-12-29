#!/usr/bin/env bash
# Drive full-cycle.sh's phase 8d VERBATIM on a slot (t_bfa91143 measurement).
# The shipped helper and the shipped block are extracted from the committed
# script, not retyped: this is the code the cycle runs, with a fake log dir.
set -uo pipefail
SCRIPT="${SCRIPT:-${DATALAB:-/opt/data-lab}/e2e-testing/full-cycle.sh}"
DATALAB="${DATALAB:-/opt/data-lab}"
LOG_DIR="${LOG_DIR:-/tmp/e2e-controls}"
RUN_TAG="measure_$(date +%s)"
mkdir -p "$LOG_DIR"
IP="${IP:-192.168.3.6}"
FAILED=""
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED="$FAILED $1"; }

eval "$(sed -n '/^control_run() {/,/^}/p' "$SCRIPT")"
type control_run >/dev/null 2>&1 || { echo "FATAL: control_run() not found in $SCRIPT"; exit 1; }
# The CSP helper (t_37ce8964): the 8d block calls it from the battery function.
eval "$(sed -n '/^airflow_csp_control() {/,/^}/p' "$SCRIPT")"
type airflow_csp_control >/dev/null 2>&1 || { echo "FATAL: airflow_csp_control() not found in $SCRIPT"; exit 1; }
{
  echo "battery() {"
  sed -n '/^  # --- 8d: the slot-only control battery/,/^  fi$/p' "$SCRIPT"
  echo "}"
} >"/tmp/battery_fn.$$"
. "/tmp/battery_fn.$$"
type battery >/dev/null 2>&1 || { echo "FATAL: the 8d block did not extract into a function"; exit 1; }
# An empty body still `type`s as a function, so prove the block has the calls in it
# before running it — a moved marker must fail the driver, not report a green nothing.
grep -q 'control_run "column-profile.sh"' "/tmp/battery_fn.$$" \
  || { echo "FATAL: the extracted 8d block is empty — its marker moved in $SCRIPT"; exit 1; }
grep -q 'control_run "test-csp-proxy.py"' "/tmp/battery_fn.$$" \
  || { echo "FATAL: the extracted 8d block lacks the CSP checks — its marker moved in $SCRIPT"; exit 1; }
echo "=== phase 8d, extracted verbatim from $SCRIPT (git $(git -C "$DATALAB" rev-parse --short HEAD)) ==="
battery
echo
echo "FAILED=[${FAILED# }]"
[ -z "$FAILED" ]
