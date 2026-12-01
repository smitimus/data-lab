#!/usr/bin/env bash
# Offline tests for full-cycle.sh's raw_contract_gate() — phase 8a-0 (t_0d0162a3).
#
# WHAT THIS PROVES, AND WHY IT HAS TO EXIST
# -----------------------------------------
# The gate compares ci/raw_columns.py against a LIVE landzone, so it can only run
# on a slot. Its predecessor was a step in the static job of
# .github/workflows/data-lab-ci.yml with `PGURL: host=localhost`, which a
# GitHub-hosted runner can never satisfy: the guard printed
# `note: EDW unreachable (OperationalError: connection refused)` and `--require`
# made that exit 1, so the step could never pass and the three steps after it
# never ran (run 46683889389). Nothing in CI can catch that class of defect again
# once the step is gone — a phase that quietly loses `--require`, or grows a
# libpq conninfo, or reports a skip as a pass, would read green on every cycle.
#
# So this suite pins what the shipped function actually does, offline and with no
# database: the function body is EXTRACTED from the script under test (the
# test-full-cycle-no-wipe.sh idiom) and run against a stub guard, so the code
# proven is the code that ships.
#
# usage: bash test-raw-contract-gate.sh [path/to/full-cycle.sh]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
FULL="${1:-$HERE/full-cycle.sh}"
WORK="$(mktemp -d)"
PASSED=0
FAILED=0
pass() { PASSED=$((PASSED + 1)); echo "  ok   $*"; }
fail() { FAILED=$((FAILED + 1)); echo "  FAIL $*"; }

if [ ! -f "$FULL" ]; then
  echo "FATAL: $FULL not found"
  exit 1
fi

BODY="$(sed -n '/^raw_contract_gate() {/,/^}/p' "$FULL")"
if [ -z "$BODY" ]; then
  echo "FATAL: raw_contract_gate() not found in $FULL — the extraction cannot be built."
  echo "       (If the function was renamed, update this test's extraction, do not delete it:"
  echo "        without it the phase is unwatched.)"
  exit 1
fi
printf '%s\n' "$BODY" > "$WORK/gate.sh"

echo "== A. the shipped function's shape"
# --require is the whole point: the guard's default turns an unreachable EDW
# into exit 0, and a skip on a cycle is exactly the silence this gate removes.
grep -qF -- '--require' "$WORK/gate.sh" \
  && pass "the gate passes --require (an unreachable EDW cannot be a skip)" \
  || fail "the gate does not pass --require — an unreachable EDW would exit 0 and read as a pass"
# --psql-cmd is the only transport that works on a slot: no psycopg2, no pip and
# no role password on the guest host.
grep -qF -- '--psql-cmd' "$WORK/gate.sh" \
  && pass "the gate reads the EDW through --psql-cmd" \
  || fail "the gate does not pass --psql-cmd — it would need libpq, which the slot host does not have"
grep -qF -- 'docker exec -i postgres psql' "$WORK/gate.sh" \
  && pass "the psql transport is the slot's own docker exec" \
  || fail "the psql transport does not name docker exec -i postgres psql"
grep -qF -- 'check_raw_columns_fresh.py' "$WORK/gate.sh" \
  && pass "the gate runs ci/check_raw_columns_fresh.py" \
  || fail "the gate does not run ci/check_raw_columns_fresh.py"
# The defect this card fixes, asserted as absent: a conninfo pinning the EDW to
# localhost, which is the RUNNER on a GitHub-hosted job and the host on a slot.
if grep -qE -- '--pgurl|host=localhost' "$WORK/gate.sh"; then
  fail "the gate still carries a libpq conninfo / localhost — that is the CI wiring this card removed"
else
  pass "no libpq conninfo / host=localhost anywhere in the gate"
fi
# A cycle must record a verdict either way; a bare `python3 …` with no pass/fail
# would let the guard's exit code vanish.
grep -qF -- 'pass "' "$WORK/gate.sh" && grep -qF -- 'fail "' "$WORK/gate.sh" \
  && pass "the gate records both verdicts (pass and fail) into the phase result" \
  || fail "the gate does not record a verdict — its exit code would not reach the cycle's FAILED list"

echo
echo "== B. control flow, driven with a stub guard"
TREE="$WORK/tree"
mkdir -p "$TREE/ci"
cat > "$TREE/ci/check_raw_columns_fresh.py" <<'PY'
import os, sys
argv = sys.argv[1:]
print("snapshot : 41 tables / 570 columns (dumped 2026-11-29)")
print("read via : psql (stub)")
print("ARGV " + " ".join(argv))
if "--require" not in argv or "--psql-cmd" not in argv:
    print("stub: the caller dropped --require/--psql-cmd", file=sys.stderr)
    raise SystemExit(2)
if os.environ.get("STUB_UNREACHABLE") == "1":
    print("note: EDW unreachable (RuntimeError: psql exited 2: connection refused)")
    raise SystemExit(1)
raise SystemExit(int(os.environ.get("STUB_RC", "0")))
PY

# The driver supplies what full-cycle.sh supplies: DATALAB, pass() and fail().
cat > "$WORK/run.sh" <<'EOF'
set -uo pipefail
DATALAB="$1"
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; }
. "$2"
raw_contract_gate
EOF

run_gate() {  # run_gate <tree> -> "PASS/FAIL …" lines only
  bash "$WORK/run.sh" "$1" "$WORK/gate.sh" 2>&1
}

out="$(STUB_RC=0 run_gate "$TREE")"
printf '%s\n' "$out" | grep -q '^PASS  raw landzone contract current' \
  && pass "guard exit 0 -> the phase records a PASS" \
  || fail "guard exit 0 did not record a PASS (got: $(printf '%s' "$out" | tr '\n' ';'))"
printf '%s\n' "$out" | grep -q -- 'ARGV .*--require' \
  && printf '%s\n' "$out" | grep -q -- 'ARGV .*--psql-cmd docker exec -i postgres psql' \
  && pass "the stub saw --require and the docker-exec psql transport on the real invocation" \
  || fail "the invocation the stub received did not carry --require/--psql-cmd"

out="$(STUB_RC=1 run_gate "$TREE")"
printf '%s\n' "$out" | grep -q '^FAIL  raw landzone contract' \
  && pass "guard exit 1 -> the phase records a FAIL (the cycle goes red)" \
  || fail "guard exit 1 did not record a FAIL (got: $(printf '%s' "$out" | tr '\n' ';'))"
printf '%s\n' "$out" | grep -q '^PASS  raw landzone' \
  && fail "guard exit 1 also recorded a PASS" \
  || pass "guard exit 1 records no PASS"

# The exact message that made the CI step unreachable, through this path: it must
# still be a FAIL, never a skip dressed as success.
out="$(STUB_UNREACHABLE=1 run_gate "$TREE")"
printf '%s\n' "$out" | grep -q '^FAIL  raw landzone contract' \
  && pass "'EDW unreachable' is a FAIL through the phase, not a skip" \
  || fail "'EDW unreachable' did not fail the phase — that is the CI defect restored"

# A gate that is not there (tree missing the guard, python3 unable to run it)
# must fail the phase: an unwatched comparison is not a green one.
mkdir -p "$WORK/empty"
out="$(run_gate "$WORK/empty")"
printf '%s\n' "$out" | grep -q '^FAIL  raw landzone contract' \
  && pass "a missing guard fails the phase instead of passing silently" \
  || fail "a missing guard did not fail the phase"

echo
echo "$PASSED passed, $FAILED failed"
[ "$FAILED" -eq 0 ] || exit 1
