#!/usr/bin/env bash
# Mutation harness for ci/check_slot_tree_freshness.py.
#
# A suite that is green proves nothing unless it CAN be red. Each mutation below
# breaks the guard in a specific, plausible way and asserts the suite catches
# it. The two that matter most:
#
#   M1  drop the missing-model check  -> case 2 must fail, and this is the
#       exact blind spot that made check_slot_test_parity.py inadequate for
#       this incident.
#   M2  drop the ref check            -> cases 3 and 9 must fail.
#
#   bash ci/tests/mutate_slot_tree_freshness.sh
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
GUARD="$HERE/../check_slot_tree_freshness.py"
SUITE="$HERE/test_check_slot_tree_freshness.py"
BACKUP="$(mktemp)"; TMP="$(mktemp -d)"
trap 'cp "$BACKUP" "$GUARD"; rm -f "$BACKUP"; rm -rf "$TMP"' EXIT
cp "$GUARD" "$BACKUP"

fails=0
mutate() { # mutate <name> <python-expression-that-rewrites-src>
  local name="$1" expr="$2"
  cp "$BACKUP" "$GUARD"
  python3 - "$GUARD" "$TMP/out.py" <<PY
import sys
src = open(sys.argv[1], encoding="utf-8").read()
$expr
open(sys.argv[2], "w", encoding="utf-8").write(src)
PY
  # A mutation whose target text no longer exists is NOT a pass. Renaming a line
  # of the guard silently disarms its mutation, and the suite then "passes"
  # having proved nothing — so an unchanged file is a hard failure here, not a
  # skipped check. That is how M2 survived a refactor once already.
  if cmp -s "$BACKUP" "$TMP/out.py"; then
    printf '  BAD  %s — the mutation MATCHED NOTHING, so nothing was tested\n' "$name"
    printf '       (the guard'\''s source moved; update this mutation)\n'
    fails=$((fails+1)); return
  fi
  cp "$TMP/out.py" "$GUARD"
  local out rc
  out="$(python3 "$SUITE" 2>&1)"; rc=$?
  if [ "$rc" -ne 0 ]; then
    printf '  ok   %s — suite went RED as required\n' "$name"
    printf '%s\n' "$out" | grep -E '^  FAIL' | sed 's/^/          /'
  else
    printf '  BAD  %s — suite still PASSED with the guard broken\n' "$name"
    fails=$((fails+1))
  fi
}

echo "=============================================================="
echo "MUTATIONS — each must turn the suite red"
echo "=============================================================="

mutate "M1 missing-model check removed" '
src = src.replace(
    "missing = sorted(want - have)",
    "missing = []  # MUTANT")
'
mutate "M2 ref check removed" '
src = src.replace(
    "ref_mismatch = shipped is not None and head != shipped",
    "ref_mismatch = False  # MUTANT")
'
mutate "M3 behind count hardcoded to 0" '
src = src.replace(
    "behind = int(out.strip())",
    "behind = 0  # MUTANT")
'
mutate "M4 exit 2 (refused) reported as 0" '
src = src.replace("return UNVERIFIABLE", "return 0  # MUTANT")
'
mutate "M5 layer check silently skipped" '
src = src.replace("if args.check_layer:", "if False:  # MUTANT")
'
mutate "M6 on-disk walk inverted (reports every model missing)" '
src = src.replace(
    "missing = sorted(want - have)",
    "missing = sorted(have)  # MUTANT")
'
mutate "M7 max-behind bound ignored" '
src = src.replace(
    "and behind > args.max_behind:",
    "and False:  # MUTANT")
'
# Direction, not arithmetic: `shipped..head` is how far the tree is AHEAD. The
# suite once pinned that inverted form, so on the card's own shas a slot 51
# commits behind printed "behind: 0" and --max-behind permitted it. Case 4 now
# builds HEAD as an ancestor of the shipped commit, and this mutation proves the
# direction is actually asserted.
mutate "M8 behind count inverted (shipped..head counts AHEAD)" '
src = src.replace(
    "f\"{head}..{shipped}\"",
    "f\"{shipped}..{head}\"  # MUTANT")
'

echo
echo "=============================================================="
cp "$BACKUP" "$GUARD"
out="$(python3 "$SUITE" 2>&1)"; rc=$?
if [ "$rc" -eq 0 ]; then
  printf '  ok   guard restored, suite green again\n'
else
  printf '  BAD  guard restored but suite is still RED — restore failed\n'
  fails=$((fails+1))
fi

echo
if [ "$fails" -eq 0 ]; then
  echo "ALL MUTATIONS DETECTED — the suite can fail"
else
  echo "$fails MUTATION(S) SURVIVED"
fi
exit "$fails"
