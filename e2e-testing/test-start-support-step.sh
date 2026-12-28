#!/usr/bin/env bash
# Offline test for start.sh's verisim-support step (t_f335d8ce).
#
# WHAT IT PINS
#   The support stack became startable when verisim-dev published
#   `smiti/verisim-support` (t_a77de3ce). Three things then have to be true AT
#   ONCE, and each has a failure mode that a green `docker compose up` hides:
#
#     1. start.sh brings the stack up BEFORE airflow, because airflow-worker joins
#        `datalab_shared` and `support_ingest_api` addresses the source as
#        `verisim-support`. Started after airflow, the first support task fails to
#        resolve — and a source addressed by `IP` instead would have silently
#        ingested a different instance's dataset (t_05b48b69).
#     2. the image is pinned BY DIGEST and the pin is in the reviewed record
#        (docs/image-pins.lock), so the pin is a diff a reviewer sees rather than a
#        line someone re-points.
#     3. the health-probe gate runs after the stack starts and a failure goes
#        through fail_stack — a stack of its own `healthcheck:` or an old pin
#        reads `Up` with no probe at all, and silence is not health (t_14321053).
#
#   Checks 1-6 read the shipped start.sh/stop.sh. Check 7 EXTRACTS the 4d block
#   from start.sh and runs it against a stub gate, so "a probe failure fails the
#   boot" is measured rather than asserted (same technique as
#   test-start-registry-sentinel.sh). Checks 8-11 read the compose file and the
#   reviewed record. Check 12 asks compose itself what the stack would pull.
#
# usage: bash test-start-support-step.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${1:-$HERE/..}"
START="$ROOT/start.sh"
STOP="$ROOT/stop.sh"
COMPOSE="$ROOT/verisim-support/compose.yaml"
LOCK="$ROOT/docs/image-pins.lock"
# Derived from the reviewed record, not hardcoded: this test used to carry the
# 1.3.9 digest verbatim, so the next re-pin would have made it assert an old
# digest (the same stale-literal trap as t_f30e3cfd's publish-gate self-test).
# The record and compose must AGREE; the lock is the one that is checked here and
# by verify-image-pins.sh independently.
DIGEST=""
if [ -f "$LOCK" ]; then
  DIGEST="$(grep -E '^smiti/verisim-support@sha256:' "$LOCK" | head -1 | sed -E 's/.*@(sha256:[0-9a-f]{64}).*/\1/')"
fi
[ -n "$DIGEST" ] || DIGEST="sha256:0000000000000000000000000000000000000000000000000000000000000000"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() { # LABEL RC
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
contains() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 0 ;; *) check "$1" 1; echo "       want: $3" ;; esac
}
lacks() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 1; echo "       must not contain: $3" ;; *) check "$1" 0 ;; esac
}
# line_of FILE PATTERN -> 1-based line of the first literal match (0 if absent)
line_of() { grep -nF -- "$2" "$1" | head -1 | cut -d: -f1; }

echo "=== test-start-support-step: the support stack's start wiring ==="

[ -f "$START" ] || { echo "BAD: no start.sh at $START"; exit 1; }
[ -f "$COMPOSE" ] || { echo "BAD: no verisim-support/compose.yaml at $COMPOSE"; exit 1; }

# --- 1. start order ---------------------------------------------------------
echo
echo "--- 1. start.sh order: sources, then airflow ---"
L_GROCERY="$(line_of "$START" 'start_or_fail verisim-grocery')"
L_SUPPORT="$(line_of "$START" 'start_or_fail verisim-support')"
L_AIRFLOW="$(line_of "$START" 'start_or_fail airflow build')"
check "start.sh starts verisim-support" "$([ -n "$L_SUPPORT" ] && echo 0 || echo 1)"
check "  ...after verisim-grocery ($L_GROCERY < $L_SUPPORT)" \
      "$([ -n "$L_GROCERY" ] && [ -n "$L_SUPPORT" ] && [ "$L_GROCERY" -lt "$L_SUPPORT" ] && echo 0 || echo 1)"
check "  ...and BEFORE airflow ($L_SUPPORT < $L_AIRFLOW)" \
      "$([ -n "$L_SUPPORT" ] && [ -n "$L_AIRFLOW" ] && [ "$L_SUPPORT" -lt "$L_AIRFLOW" ] && echo 0 || echo 1)"

# --- 2. the probe gate follows the stack, and fails the boot ----------------
echo
echo "--- 2. the health-probe gate sits on the support step ---"
SUPPORT_PROBE_BLOCK="$(awk -v start="$L_SUPPORT" '
  NR < start { next }
  /^if \[ -x "\$STACKS\/scripts\/check-health-probe\.sh" \]; then$/ { inblock = 1 }
  inblock { print }
  inblock && /^fi$/ { exit }
' "$START")"
contains "start.sh runs the probe gate for verisim-support" \
         "$SUPPORT_PROBE_BLOCK" '--container verisim-support'
contains "  ...through fail_stack (so --continue-on-error counts it)" \
         "$SUPPORT_PROBE_BLOCK" 'fail_stack "verisim-support health probe"'
contains "  ...and names the remedy when it fails" \
         "$SUPPORT_PROBE_BLOCK" 'predates verisim 100c2bd'
L_PROBE="$(printf '%s\n' "$SUPPORT_PROBE_BLOCK" | grep -n 'check-health-probe.sh" --container verisim-support' | head -1 | cut -d: -f1)"
check "  ...and it is a real block, not a comment (body line $L_PROBE)" \
      "$([ -n "$L_PROBE" ] && echo 0 || echo 1)"

# --- 3. stop.sh tears it down, in reverse order ----------------------------
echo
echo "--- 3. stop.sh: reverse order ---"
if [ -f "$STOP" ]; then
  L_STOP_SUPPORT="$(line_of "$STOP" 'stop verisim-support')"
  L_STOP_AIRFLOW="$(line_of "$STOP" 'stop airflow')"
  check "stop.sh stops verisim-support" "$([ -n "$L_STOP_SUPPORT" ] && echo 0 || echo 1)"
  check "  ...after airflow, i.e. reverse of the start order ($L_STOP_AIRFLOW < $L_STOP_SUPPORT)" \
        "$([ -n "$L_STOP_AIRFLOW" ] && [ -n "$L_STOP_SUPPORT" ] && [ "$L_STOP_AIRFLOW" -lt "$L_STOP_SUPPORT" ] && echo 0 || echo 1)"
else
  check "stop.sh exists" 1
fi

# --- 4. the compose file: digest pin, no tag, no healthcheck, the ports ----
echo
echo "--- 4. verisim-support/compose.yaml ---"
IMAGE_LINE="$(grep -E '^[[:space:]]*image:' "$COMPOSE" | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//' | tr -d ' \r')"
check "the image names the index digest (not a tag)" \
      "$([ "$IMAGE_LINE" = "smiti/verisim-support@$DIGEST" ] && echo 0 || echo 1)"
[ "$IMAGE_LINE" = "smiti/verisim-support@$DIGEST" ] || echo "       got: $IMAGE_LINE"
lacks "  ...and no placeholder tag survives in a live line" \
      "$(grep -vE '^[[:space:]]*#' "$COMPOSE")" 'placeholder'
contains "the service is named verisim-support"  "$(cat "$COMPOSE")" 'container_name: verisim-support'
contains "  ...and joins datalab_shared"          "$(cat "$COMPOSE")" '      - datalab_shared'
contains "pull_policy: missing (no manifest chase)" "$(cat "$COMPOSE")" 'pull_policy: missing'
contains "postgres port default 5501"            "$(cat "$COMPOSE")" '${VERISIM_SUPPORT_POSTGRES_PORT:-5501}:5432'
contains "api port default 8013"                 "$(cat "$COMPOSE")" '${VERISIM_SUPPORT_API_PORT:-8013}:8000'
contains "ui port default 8503"                  "$(cat "$COMPOSE")" '${VERISIM_SUPPORT_UI_PORT:-8503}:8501'
check "no 'healthcheck:' KEY (a compose block would replace the image's probe)" \
      "$([ -z "$(grep -E '^[[:space:]]*healthcheck:' "$COMPOSE")" ] && echo 0 || echo 1)"

# --- 5. the reviewed record carries the same digest ------------------------
echo
echo "--- 5. docs/image-pins.lock ---"
if [ -f "$LOCK" ]; then
  LOCK_LINE="$(grep -E "^smiti/verisim-support@sha256:" "$LOCK" | head -1)"
  check "the lock records smiti/verisim-support" "$([ -n "$LOCK_LINE" ] && echo 0 || echo 1)"
  contains "  ...at the digest the compose file pins" "$LOCK_LINE" "$DIGEST"
  SOURCE_NOTE_RC=0
  if ! printf '%s' "$LOCK_LINE" | grep -Eq 'source commit [0-9a-f]{40}' \
     || ! printf '%s' "$LOCK_LINE" | grep -Eq 'VERSION/pyproject [0-9]+\.[0-9]+\.[0-9]+'; then
    SOURCE_NOTE_RC=1
  fi
  check "  ...with the source commit and VERSION in the note" "$SOURCE_NOTE_RC"
else
  check "docs/image-pins.lock exists" 1
fi

# --- 6. what compose itself would pull ------------------------------------
echo
echo "--- 6. docker compose config --images ---"
if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  # `config` is client-side: no daemon, no pull, no container. The unset
  # ${CONF}/${TZ}/${IP} warnings are expected in a bare checkout and irrelevant
  # to --images.
  RENDERED="$(2>/dev/null docker compose -f "$COMPOSE" config --images)"
  check "compose renders exactly the digest-pinned ref" \
        "$([ "$RENDERED" = "smiti/verisim-support@$DIGEST" ] && echo 0 || echo 1)"
  [ "$RENDERED" = "smiti/verisim-support@$DIGEST" ] || echo "       got: $RENDERED"
else
  echo "  note: docker compose is not available here — NOT PROBED (counted, not skipped silently)"
  CHECKS=$((CHECKS + 1))
fi

# --- 7. the extracted block can FAIL the boot ------------------------------
echo
echo "--- 7. the shipped block, extracted and driven (behavioural) ---"
printf '%s\n' "$SUPPORT_PROBE_BLOCK" > "$WORK/block.sh"
check "the 4d block was extractable from start.sh" \
      "$([ -s "$WORK/block.sh" ] && echo 0 || echo 1)"
mkdir -p "$WORK/tree/scripts"
run_block() { # GATE_RC CONTINUE -> prints stdout; sets RC
  cat > "$WORK/tree/scripts/check-health-probe.sh" <<'STUB'
#!/bin/bash
# stub: the real gate's contract is exit 0 = the probe in force is the image's
exit "$(cat "$(dirname "$0")/gate_rc")"
STUB
  chmod +x "$WORK/tree/scripts/check-health-probe.sh"
  echo "$1" > "$WORK/tree/scripts/gate_rc"
  (
    CONTINUE_ON_ERROR="$2"; FAILURES=0; STACKS="$WORK/tree"
    fail_stack() { # same policy as the shipped helper, for these two arms
      if $CONTINUE_ON_ERROR; then
        echo "WARNING: $1 failed (exit $2) — continuing" >&2
        FAILURES=$((FAILURES + 1))
        return 0
      fi
      exit "$2"
    }
    . "$WORK/block.sh"
    echo "REACHED_END"
  )
}
OUT_PASS="$(run_block 0 false 2>&1)"; RC_PASS=$?
contains "gate exits 0: the boot continues"        "$OUT_PASS" 'REACHED_END'
check   "gate exits 0: exit code 0"                "$([ "$RC_PASS" = 0 ] && echo 0 || echo 1)"
# The failing arm is EXPECTED to exit non-zero: an assignment would adopt that
# status and abort the run under an inherited `set -e`, before the check.
if OUT_FAIL="$(run_block 1 false 2>&1)"; then
  RC_FAIL=0
else
  RC_FAIL=$?
fi
lacks   "gate exits 1: the boot does NOT continue" "$OUT_FAIL" 'REACHED_END'
check   "gate exits 1: non-zero exit (fail_stack with --continue-on-error off)" \
        "$([ "$RC_FAIL" != 0 ] && echo 0 || echo 1)"
contains "  ...and says why"                       "$OUT_FAIL" 'is not the image'
OUT_CONT="$(run_block 1 true 2>&1)"; RC_CONT=$?
contains "gate exits 1 + --continue-on-error: counts and carries on" "$OUT_CONT" 'REACHED_END'
check   "  ...exit 0 so the remaining stacks still come up" \
        "$([ "$RC_CONT" = 0 ] && echo 0 || echo 1)"

echo
if [ "$FAILS" -gt 0 ]; then
  echo "SUPPORT-STEP TESTS: FAIL ($FAILS of $CHECKS)"
  exit 1
fi
echo "SUPPORT-STEP TESTS: PASS ($CHECKS checks)"
