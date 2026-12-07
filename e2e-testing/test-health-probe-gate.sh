#!/usr/bin/env bash
# test-health-probe-gate.sh — the NEGATIVE tests for check-health-probe.sh
# (t_14321053)
#
# The gate exists to catch a stack that answers a WEAKER health question than its
# image, and a pin whose image cannot answer at all. A gate that only ever reports
# PASS would re-create exactly the defect it was written for — the old
# `pg_isready` healthcheck passed every time it was asked, including through a
# 40-minute generator crash-loop. So every case below breaks one half and asserts
# the gate FAILS and NAMES the half.
#
# It drives the SHIPPED script against a stub `docker`, so this measures the bytes
# in scripts/check-health-probe.sh, not a re-typed copy. Nothing here needs a
# container: the stub supplies the three answers the gate reads.
#
# usage: bash test-health-probe-gate.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SRC="${1:-$(cd "$HERE/.." && pwd)}"
GATE="$SRC/scripts/check-health-probe.sh"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() {
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}

echo "=== check-health-probe.sh: the probe in force must be the image's own"
echo "gate: $GATE"

[ -f "$GATE" ] || { echo "  BAD  $GATE is missing" >&2; exit 1; }
bash -n "$GATE" && check "the gate parses (bash -n)" 0 || check "the gate parses (bash -n)" 1

# --- the stub docker --------------------------------------------------------
# Three answers, one per call the gate makes. HEALTH_MODE selects the state:
#   match      image has the probe, container carries the identical object (the
#              delete-the-block result)
#   oldpin     image has NO probe (a pin predating verisim t_59aff4a9) — the
#              fallback-pin trap: container would sit at 'Up' with no health
#   override   compose re-declares a weaker probe (the pre-fix stats query)
#   drift      same command, different interval — the silent-copy case
#   missing    no such container
#   noimage    the container exists but its image cannot be read
mkdir -p "$WORK/stub"
cat > "$WORK/stub/docker" <<'EOS'
#!/usr/bin/env bash
MODE="${HEALTH_MODE:-match}"
IMG='{"Test":["CMD","/usr/local/bin/verisim-healthcheck"],"Interval":30000000000,"Timeout":10000000000,"StartPeriod":180000000000,"Retries":4}'
WEAK='{"Test":["CMD-SHELL","psql -U verisim -d grocery -tAc \"select 1 from control.generation_stats where recorded_at > now() - interval '\''5 minutes'\'' limit 1\" | grep -qx 1"],"Interval":30000000000,"Timeout":10000000000,"StartPeriod":180000000000,"Retries":4}'
case "$*" in
  *"image inspect"*)
    # docker image inspect <id> --format '{{json .Config.Healthcheck}}'
    if [ "$MODE" = noimage ]; then exit 1; fi
    if [ "$MODE" = oldpin ]; then echo null; else echo "$IMG"; fi
    exit 0 ;;
  *"--format {{.Image}}"*)
    if [ "$MODE" = missing ]; then exit 1; fi
    echo sha256:1111111111111111111111111111111111111111111111111111111111111111
    exit 0 ;;
  *"--format {{json .Config.Healthcheck}}"*)
    case "$MODE" in
      match)    echo "$IMG" ;;
      oldpin)   echo null ;;                 # nothing in force: the image has none
      override) echo "$WEAK" ;;
      drift)    echo "${IMG/\"Retries\":4/\"Retries\":10}" ;;
      *)        exit 1 ;;
    esac
    exit 0 ;;
esac
exit 0
EOS
chmod +x "$WORK/stub/docker"
export PATH="$WORK/stub:$PATH"

run_gate() { # run_gate <mode> [extra args...] -> OUT, RC
  export HEALTH_MODE="$1"; shift
  # Cases expect the gate to FAIL for several modes; an assignment would adopt
  # that status and abort under an inherited `set -e`.
  if OUT="$(bash "$GATE" "$@" 2>&1)"; then
    RC=0
  else
    RC=$?
  fi
}

# --- 1. the fixed stack: the image's probe, unmodified ----------------------
run_gate match --container verisim-grocery
check "image probe + no override: PASSES" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
check "  ...and says the probe is the image's own" \
  "$(printf '%s' "$OUT" | grep -qF "runs the image's own health check" && echo 0 || echo 1)"

# --- 2. a pin that predates the probe --------------------------------------
# The tracked fallback (1.3.6) is exactly this. Deleting the compose block is
# correct for a probed image and invisible for an unprobed one, so the gate has to
# be the thing that notices.
run_gate oldpin --container verisim-grocery
check "image with NO probe (old pin): FAILS" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
check "  ...names the omission, not just a non-zero exit" \
  "$(printf '%s' "$OUT" | grep -qF 'carries no HEALTHCHECK' && echo 0 || echo 1)"
check "  ...names the remedy (re-pin to a build from verisim >= 100c2bd)" \
  "$(printf '%s' "$OUT" | grep -qF 'pin-image.sh sha256:<digest>' && echo 0 || echo 1)"

# --- 3. a compose block that overrides with a weaker probe -----------------
# This is the defect this card closed: pre-fix, verisim-grocery/compose.yaml
# declared exactly the stats query in $WEAK.
run_gate override --container verisim-grocery
check "compose override (weaker probe): FAILS" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
check "  ...names the override and both commands" \
  "$(printf '%s' "$OUT" | grep -qF 'OVERRIDDEN' && printf '%s' "$OUT" | grep -qF 'psql -U verisim' && echo 0 || echo 1)"
check "  ...points at the 'healthcheck:' block as the thing to delete" \
  "$(printf '%s' "$OUT" | grep -qF 'Delete the block' && echo 0 || echo 1)"

# --- 4. the silent copy: same command, different interval ------------------
# A reviewer reading the YAML would call this "aligned". It is still an override:
# the window/retry budget now lives in two files and only one of them runs.
run_gate drift --container verisim-grocery
check "same command, different interval: FAILS (drift is an override too)" \
  "$([ "$RC" = 1 ] && echo 0 || echo 1)"

# --- 5. nothing to ask ------------------------------------------------------
run_gate missing --container verisim-grocery
check "no such container: exit 2, not a health verdict" "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# A container whose image cannot be read is also "cannot ask": reporting it as
# "no probe" would send an operator to re-pin an image that is simply absent.
run_gate noimage --container verisim-grocery
check "unreadable image: exit 2, not 'the image has no probe'" "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# --- 6. usage ---------------------------------------------------------------
OUT="$(bash "$GATE" --help 2>&1)"; RC=$?
check "--help exits 0 and documents the exit codes" \
  "$([ "$RC" = 0 ] && printf '%s' "$OUT" | grep -qF 'exit 2 = could not ask' && echo 0 || echo 1)"

# --- 7. the tree this ships with declares no healthcheck -------------------
# A text check for `healthcheck:` would trip over the compose file's own comments
# (which discuss the deletion), so assert the YAML key itself: a line that starts
# the key at the service's indentation level.
if grep -qE '^[[:space:]]+healthcheck:[[:space:]]*$' "$SRC/verisim-grocery/compose.yaml"; then
  check "verisim-grocery/compose.yaml declares no healthcheck block" 1
else
  check "verisim-grocery/compose.yaml declares no healthcheck block" 0
fi

echo
if [ "$FAILS" = 0 ]; then echo "PROBE-GATE TESTS: PASS ($CHECKS assertions)"; exit 0
else echo "PROBE-GATE TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
