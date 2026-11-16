#!/usr/bin/env bash
# Off-network test for the full-cycle.sh slot-policy gate (kanban t_c4a08365).
#
# The gate is the answer to "how does a PR gate stop pointing at prod by accident":
# a slot's ROLE in infra/slots.yaml says whether it may be the target of an e2e,
# deploy.sh records that answer on the guest (/var/lib/data-lab/slot.json), and
# this harness refuses to wipe/re-seed a slot whose role says `e2e: false`.
#
# What is under test is the DECISION, not the phases: every case stops inside or
# just after the gate, so no docker, no stack and no network are involved.
#
#   refused   a prod slot's slot.json -> exit 2, the role and the reason named
#   allowed   a staging slot's slot.json -> the gate passes (phases then fail on
#             a stubbed docker, which is not what this test is about)
#   env       SLOT_E2E=0 overrides a staging slot.json -> refused (an operator
#             may override deliberately; the override is visible in the output)
#   unknown   no slot.json -> a NOTE, not a refusal (manual runs on slots deployed
#             before this gate existed must keep working)
#   garbage   an unreadable slot.json -> unknown, never a silent pass
#
# usage: bash test-slot-policy.sh [path/to/full-cycle.sh]
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${1:-$HERE/full-cycle.sh}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
[ -f "$SCRIPT" ] || { echo "missing: $SCRIPT"; exit 1; }

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS+1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL+1)); }
have() { grep -qF -- "$2" <<< "$1"; }
needs()  { if have "$2" "$3"; then ok "$1"; else bad "$1 (missing: $3)"; fi; }
forbid() { if have "$2" "$3"; then bad "$1 (found: $3)"; else ok "$1"; fi; }

# A docker that answers nothing: any phase that gets that far fails immediately
# instead of waiting on a real stack.
mkdir -p "$WORK/bin"
cat > "$WORK/bin/docker" <<'STUB'
#!/usr/bin/env bash
exit 1
STUB
chmod +x "$WORK/bin/docker"

# run_case <name> <slot.json|-> [env assignments...]
run_case() {
  local name="$1" state="$2"; shift 2
  rm -rf "$WORK/state" "$WORK/logs"; mkdir -p "$WORK/state"
  if [ "$state" = "-" ]; then rm -f "$WORK/state/slot.json"; else printf '%s\n' "$state" > "$WORK/state/slot.json"; fi
  set +e
  ( PATH="$WORK/bin:$PATH" DATALAB="$WORK/no-stack" LOG_DIR="$WORK/logs" \
    SLOT_STATE_FILE="$WORK/state/slot.json" "$@" \
    timeout 60 bash "$SCRIPT" --verify ) > "$WORK/out" 2>&1
  RC=$?
  set +e
  OUT="$(cat "$WORK/out")"
  echo "  [case $name] exit $RC"
}

echo "== a prod slot refuses the e2e, by name and reason =="
run_case prod '{"vmid": 109, "name": "prod", "role": "prod", "e2e": false}'
[ "$RC" = "2" ] && ok "exit 2 (refusal, not a usage error elsewhere)" || bad "exit $RC, wanted 2"
needs "names the role"        "$OUT" "role 'prod'"
needs "names the reason"      "$OUT" "e2e: false"
needs "says REFUSED"          "$OUT" "REFUSED"
needs "points at a valid target" "$OUT" "e2e: true"
forbid "did not start a phase"  "$OUT" "PASS  "
[ -d "$WORK/logs" ] && bad "created a log dir for a refused run" || ok "no log dir created"

echo
echo "== a staging slot passes the gate =="
run_case staging '{"vmid": 106, "name": "staging", "role": "staging", "e2e": true, "ip": "10.9.9.6"}'
needs "reports the slot it thinks it is" "$OUT" "slot: staging role=staging e2e=true"
needs "probes the slot's DECLARED address, not the route's" "$OUT" "ip=10.9.9.6"
forbid "was not refused"                 "$OUT" "REFUSED: slot"
[ "$RC" = "2" ] && bad "gate refused a staging slot (exit 2)" || ok "gate passed (exit $RC)"

echo
echo "== SLOT_E2E=0 overrides a staging slot.json =="
run_case override '{"vmid": 106, "name": "staging", "role": "staging", "e2e": true}' env SLOT_E2E=0 SLOT_ROLE=prod
[ "$RC" = "2" ] && ok "exit 2" || bad "exit $RC, wanted 2"
needs "names the overridden role" "$OUT" "role 'prod'"

echo
echo "== no slot.json: reported as unknown, not refused =="
run_case unknown -
needs "says the policy was not checked" "$OUT" "e2e policy was NOT"
[ "$RC" = "2" ] && bad "refused an unidentified slot (breaks manual runs)" || ok "proceeded (exit $RC)"

echo
echo "== an unreadable slot.json is unknown, never a pass =="
run_case garbage '{not json at all'
needs "says the policy was not checked" "$OUT" "e2e policy was NOT"
[ "$RC" = "2" ] && bad "refused an unidentified slot" || ok "proceeded (exit $RC)"

echo
echo "== the gate runs before any phase (it is not buried in verify) =="
if grep -q 'slot policy gate' "$SCRIPT" && awk '/slot policy gate/{seen=1} seen && /^mkdir -p "\$LOG_DIR"/{found=1; exit} END{exit(found?0:1)}' "$SCRIPT"; then
  ok "the gate precedes the log/phase setup"
else
  bad "the gate is not before the phase setup"
fi

echo
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = "0" ] || exit 1
