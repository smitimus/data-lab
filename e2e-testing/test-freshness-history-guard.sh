#!/usr/bin/env bash
# Negative control for test_freshness_history.py (t_c033bbf2).
#
# A guard that cannot fail proves nothing. This reintroduces each failure mode
# the guard exists to catch, in a COPY of the tree, and asserts the guard goes
# red naming the right case.
#
# TWO THINGS WENT WRONG HERE FIRST, both worth recording because a negative
# control that cannot fail is worse than no control — it reports success:
#
#  1. The verdict was computed by grepping the guard's output for the case NAME,
#     which matches the "PASS <name>" lines too, so all four mutants were
#     reported as caught while the suite was green in all four runs.
#  2. The mutations never applied at all. They were fed to the container with
#     `docker exec <c> python - <<'HEREDOC'`, and plain `docker exec` does NOT
#     forward stdin — the `-i` flag is required. The heredoc was discarded, the
#     python read an empty program, and the file was never modified.
#
# So each mutant now (a) asserts its anchor string exists before patching, so a
# refactor cannot silently turn the patch into a no-op, and (b) verifies the
# mutation landed BEFORE the guard runs, reporting a failed mutation as a
# control failure rather than as a caught mutant.
#
# Read-only against the deployed checkout: all work happens in a scratch copy
# under /tmp inside the worker container.
#
# Usage (from a host that can reach the slot):
#   bash e2e-testing/test-freshness-history-guard.sh
#   CONTAINER=airflow-worker bash ...     # override the container name
#   DEPLOYED_DAGS=/path/in/container bash ...  # override the tree that is copied
set -u

CAND=/tmp/t_c033bbf2_neg
# The pristine tree this control mutates: a fresh COPY of the deployed dags tree,
# staged from inside the container on every run. It used to be the caller's job
# ("Stage it first if absent"), which is precisely how this suite ended up with no
# caller at all: without a staged copy the first guard run dies on a missing
# directory, and a stale copy silently patches code the slot no longer runs (its
# anchors stop matching and a broken control reads like a caught mutant).
BASE="${BASE:-/tmp/t_c033bbf2_cand}"
CONTAINER="${CONTAINER:-airflow-worker}"
DEPLOYED_DAGS="${DEPLOYED_DAGS:-/opt/airflow/dags}"

if ! docker exec "$CONTAINER" true >/dev/null 2>&1; then
  echo "REFUSED: container '$CONTAINER' is not running — this control mutates a copy"
  echo "         of the DEPLOYED dags tree, which only a live slot has."
  exit 2
fi
if ! docker exec "$CONTAINER" bash -c "rm -rf '$BASE' && cp -a '$DEPLOYED_DAGS' '$BASE'" >/dev/null 2>&1; then
  echo "REFUSED: could not stage $DEPLOYED_DAGS as $BASE inside $CONTAINER"
  exit 2
fi
echo "staged: $DEPLOYED_DAGS -> $CONTAINER:$BASE (fresh copy, every run)"

PASSN=0
FAILN=0
ok() { PASSN=$((PASSN+1)); echo "PASS $*"; }
no() { FAILN=$((FAILN+1)); echo "FAIL $*"; }

# The guard prints "PASS <case> — detail" or "FAIL <case> — detail", so the
# marker must be anchored at the start of a line.
failed_case() { echo "$1" | grep -q "^FAIL .*$2"; }

reset_tree() {
  docker exec "$CONTAINER" bash -c "rm -rf $CAND && cp -a $BASE $CAND" >/dev/null 2>&1
}

run_guard() {
  docker exec -e DAGS_DIR="$CAND" -e LOADER="$CAND/tools/record_source_freshness.py" \
    "$CONTAINER" python "$CAND/tests/test_freshness_history.py" 2>&1 \
    | grep -v "secret_key\|py.warnings"
}

# Verify the mutation actually landed: the patched-away pattern must be gone.
# Checked BEFORE the guard runs, so "the mutation did not apply" can never be
# misread as "the guard caught it".
#
# `grep -c` prints a count AND exits non-zero when the count is 0, so the naive
# `$(grep -c ... || echo 0)` yields the two-line string "0\n0" and `[ "$n" -eq 0 ]`
# dies with "integer expression expected" — which is what silently disarmed the
# first two runs of this control. Counting occurrences in ONE command with an
# explicit success path avoids that entirely: grep -o | wc -l always exits 0.
assert_gone() {
  local desc="$1" pattern="$2" file="$3" n
  n=$(docker exec "$CONTAINER" bash -c \
        "grep -o -F -- '$pattern' '$CAND/$file' 2>/dev/null | wc -l" | tr -d ' \r')
  case "$n" in
    ''|*[!0-9]*) n=0 ;;
  esac
  if [ "$n" -eq 0 ]; then
    echo "      (mutation landed: '$pattern' is gone from $file)"
    return 0
  fi
  no "$desc — MUTATION NEVER APPLIED ($n occurrence(s) still there; this is a broken control, not a caught mutant)"
  echo "      '$pattern' still present in $CAND/$file"
  return 1
}

# patch_file <file> <python-expr producing the new text>
# The python is passed with -c, never on stdin: stdin is not forwarded by
# `docker exec` without -i, which is what silently no-op'd the first version.
patch_file() {
  local file="$1" expr="$2"
  docker exec "$CONTAINER" python -c "
import sys
p = '$CAND/$file'
t = open(p).read()
$expr
" 2>&1
}

# Verify a mutation landed by the presence of the NEW text. Needed where the
# replacement still CONTAINS the string that was patched away (mutant 2 turns
# `t_freshness >> t_record_freshness` into
# `t_freshness >> t_record_freshness >> t_test_sources`), which assert_gone
# cannot see.
assert_present() {
  local desc="$1" pattern="$2" file="$3" n
  n=$(docker exec "$CONTAINER" bash -c \
        "grep -o -F -- '$pattern' '$CAND/$file' 2>/dev/null | wc -l" | tr -d ' \r')
  case "$n" in
    ''|*[!0-9]*) n=0 ;;
  esac
  if [ "$n" -gt 0 ]; then
    echo "      (mutation landed: '$pattern' is now in $file)"
    return 0
  fi
  no "$desc — MUTATION NEVER APPLIED (this is a broken control, not a caught mutant)"
  return 1
}

if ! docker exec "$CONTAINER" test -f "$BASE/tests/test_freshness_history.py" 2>/dev/null; then
  echo "ERROR: pristine tree not staged at $BASE inside $CONTAINER."
  echo "  docker cp <candidate>/airflow/dags $CONTAINER:$BASE"
  exit 2
fi

echo "=== control: the unmutated tree must be green ==="
reset_tree
OUT=$(run_guard)
echo "$OUT" | tail -2
if echo "$OUT" | grep -q "0 failed"; then
  ok "baseline green"
else
  no "baseline green"
  echo "$OUT" | grep "^FAIL" | sed 's/^/      /'
fi

echo
echo "=== mutant 1: recorder on the default all_success rule ==="
echo "    the healthy-runs-only trap: a stale source would leave no row at all"
reset_tree
patch_file grocery_freshness.py '
old = "        trigger_rule=TriggerRule.ALL_DONE,\n"
assert old in t, "ANCHOR MISSING: grocery_freshness.py no longer has this line"
open(p, "w").write(t.replace(old, ""))
print("      patched out trigger_rule=TriggerRule.ALL_DONE")
' | sed 's/^/  /'
if assert_gone "mutant 1" "trigger_rule=TriggerRule.ALL_DONE" "grocery_freshness.py"; then
  OUT=$(run_guard)
  echo "$OUT" | grep -E "^FAIL 2a grocery_freshness|passed," | sed 's/^/    /'
  if failed_case "$OUT" "2a grocery_freshness: recorder uses trigger_rule=all_done"; then
    ok "mutant 1 caught (2a fires)"
  else
    no "mutant 1 ESCAPED — guard stayed green"
  fi
fi

echo
echo "=== mutant 2: recorder chained INTO the pipeline (can block transforms) ==="
reset_tree
patch_file grocery_dbt.py '
old = "    t_freshness >> t_record_freshness\n"
assert old in t, "ANCHOR MISSING: grocery_dbt.py no longer has this edge"
open(p, "w").write(t.replace(old, "    t_freshness >> t_record_freshness >> t_test_sources\n"))
print("      chained record_source_freshness into the pipeline")
' | sed 's/^/  /'
if assert_present "mutant 2" "t_record_freshness >> t_test_sources" "grocery_dbt.py"; then
  OUT=$(run_guard)
  echo "$OUT" | grep -E "^FAIL 3a grocery_dbt|passed," | sed 's/^/    /'
  if failed_case "$OUT" "3a grocery_dbt: recorder is a LEAF"; then
    ok "mutant 2 caught (3a fires)"
  else
    no "mutant 2 ESCAPED — guard stayed green"
  fi
fi

echo
echo "=== mutant 3: loader trusts dbt's report and ignores the manifest ==="
echo "    the missing-table bug: a dropped raw table would record NOTHING"
reset_tree
patch_file tools/record_source_freshness.py '
old = "    for unique_id, decl in declared.items():"
assert old in t, "ANCHOR MISSING: build_rows no longer iterates declared"
new = ("    for unique_id, result in reported.items():\n"
       "        decl = declared.get(unique_id, {})")
open(p, "w").write(t.replace(old, new))
print("      build_rows now iterates the REPORT, not the manifest")
' | sed 's/^/  /'
if assert_gone "mutant 3" "for unique_id, decl in declared.items():" "tools/record_source_freshness.py"; then
  OUT=$(run_guard)
  echo "$OUT" | grep -E "^FAIL 4b|passed," | sed 's/^/    /'
  if failed_case "$OUT" "4b a source missing from dbt's report is still recorded"; then
    ok "mutant 3 caught (4b fires)"
  else
    no "mutant 3 ESCAPED — guard stayed green"
  fi
fi

echo
echo "=== mutant 4: history keyed on dbt's unique_id (forks on a block rename) ==="
reset_tree
patch_file tools/record_source_freshness.py '
old = "    primary key (snapshotted_at, source_schema, source_table)"
assert old in t, "ANCHOR MISSING: the DDL primary key changed"
open(p, "w").write(t.replace(old, "    primary key (snapshotted_at, unique_id)"))
print("      re-keyed the history table on unique_id")
' | sed 's/^/  /'
if assert_gone "mutant 4" "primary key (snapshotted_at, source_schema, source_table)" "tools/record_source_freshness.py"; then
  OUT=$(run_guard)
  echo "$OUT" | grep -E "^FAIL 4d|passed," | sed 's/^/    /'
  if failed_case "$OUT" "4d the history key is"; then
    ok "mutant 4 caught (4d fires)"
  else
    no "mutant 4 ESCAPED — guard stayed green"
  fi
fi

echo
echo "=== mutant 5: exit code keyed on rows INSERTED (fails every retry) ==="
echo "    the bug a live re-run's own output caught: \"recorded\": 0, rc=1"
reset_tree
patch_file tools/record_source_freshness.py '
old = "    if summary.get(\"rows\"):"
assert old in t, "ANCHOR MISSING: the exit-code predicate changed"
open(p, "w").write(t.replace(old, "    if summary.get(\"recorded\"):"))
print("      exit code now keys on recorded, not rows")
' | sed 's/^/  /'
if assert_present "mutant 5" "summary.get(\"recorded\")" "tools/record_source_freshness.py"; then
  OUT=$(run_guard)
  echo "$OUT" | grep -E "^FAIL 4e|passed," | sed 's/^/    /'
  if failed_case "$OUT" "4e exit code keys on rows BUILT"; then
    ok "mutant 5 caught (4e fires)"
  else
    no "mutant 5 ESCAPED — guard stayed green"
  fi
fi

echo
echo "=== cleanup ==="
docker exec "$CONTAINER" bash -c "rm -rf $CAND" >/dev/null 2>&1
echo "    scratch tree removed"
echo
echo "NEGATIVE CONTROL: $PASSN passed, $FAILN failed"
if [ "$FAILN" -eq 0 ]; then
  echo "ALL MUTANTS CAUGHT — the guard is load-bearing"
  exit 0
fi
echo "CONTROL FAILED — do NOT read this as 'the guard caught them'"
exit 1