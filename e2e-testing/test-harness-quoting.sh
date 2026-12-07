#!/usr/bin/env bash
# test-harness-quoting.sh — the static guard for single-quoted `bash -c '…'` bodies.
#
# WHY. The harness passes a whole shell program to a container as ONE
# single-quoted argument:
#
#     docker exec airflow-apiserver bash -c '
#       airflow dags unpause -y grocery_complete_pipeline >/dev/null 2>&1
#       …
#       airflow dags unpause -y grocery_semantic_serve >/dev/null 2>&1'
#
# An apostrophe anywhere inside that body ends the string early. Bash then hands
# the remaining lines to `bash -c` as EXTRA ARGV ($0, $1, …), which it does not
# execute — and `bash -n` still passes, because the quotes re-sync on a later
# possessive. Measured on test/107 (t_f4bd4e9b, 2026-11-23) on code that had
# been on main since ee40e76: one possessive in a comment inside the phase-6
# body cut it after the third unpause, so grocery_retention and
# grocery_semantic_serve were still `is_paused=t` while the only symptom in the
# phase log was `full-cycle.sh: line 711: 1 … ambiguous redirect`. The umbrella
# pipeline's `serve` task waits on that DAG, so the cycle would have failed at
# its 20-minute timeout and been reported as a pipeline timeout — never as a
# quoting bug. c2ef099 reworded the possessives; this guard is the class fix.
#
# WHAT. e2e-testing/lib/audit_quoted_bodies.py scans EVERY *.sh in the tree and
# reports, at the line of the `bash -c '` opener:
#
#   * a quote that ends a body from INSIDE a word (an apostrophe: `cycle's`), and
#   * a body whose closing quote is followed by prose instead of a separator
#     (`|`, `&&`, `;`, `2>`, `)`, end of line, …) — what a broken body leaves.
#
# It is static: no docker, no network, no slot, no writes. The self-check below
# then proves the detector BOTH ways on throwaway copies of the tree — every
# case plants a break and asserts it is named, because a guard that has only
# ever said "clean" is not a guard.
#
# usage: bash e2e-testing/test-harness-quoting.sh [--no-self-check] [path/to/data-lab]
# exit:  0 clean and every self-check case behaved · 1 a finding, or a self-check
#        case that did not behave · 2 bad invocation / missing engine
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="$(cd "$HERE/.." && pwd)"
ENGINE="$HERE/lib/audit_quoted_bodies.py"
SELF_CHECK=1

usage() {
  cat <<'USAGE'
usage: bash e2e-testing/test-harness-quoting.sh [--no-self-check] [path/to/data-lab]
exit:  0 clean and every self-check case behaved · 1 a finding, or a self-check
       case that did not behave · 2 bad invocation / missing engine
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --no-self-check) SELF_CHECK=0 ;;
    -h|--help) usage; exit 0 ;;
    -*) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
    *)  [ -d "$1" ] || { echo "not a directory: $1" >&2; exit 2; }
        SRC="$(cd "$1" && pwd)" ;;
  esac
  shift
done

[ -f "$ENGINE" ] || { echo "missing engine: $ENGINE" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 2; }

echo "=== harness quoting: single-quoted bash/sh -c bodies"
echo "tree:   $SRC"
echo "engine: ${ENGINE#"$SRC"/}"
echo

# ---------------------------------------------------------------- the tree ---
python3 "$ENGINE" "$SRC"
SCAN_RC=$?
if [ "$SCAN_RC" -ne 0 ]; then
  echo
  echo "FAIL: a single-quoted \`bash -c\` body in the tree is not one argument."
  echo "      Reword the possessive (or write \"the X of Y\"), or — if the text"
  echo "      after the closing quote is prose — close the body before it."
  exit 1
fi

[ "$SELF_CHECK" = 1 ] || { echo; echo "GUARD: PASS (tree scan only)"; exit 0; }

# ------------------------------------------------------------- self-check ---
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/harness-quoting.XXXXXX")"
trap 'rm -rf "$TMPROOT"' EXIT
OUT="$TMPROOT/out"
PASS=0; FAIL=0
GREEN=$'\033[32m'; RED=$'\033[31m'; OFF=$'\033[0m'
[ -t 1 ] || { GREEN=""; RED=""; OFF=""; }
RC=0

ok()  { PASS=$((PASS+1)); printf '  %sok%s   %s\n' "$GREEN" "$OFF" "$1"; }
bad() { FAIL=$((FAIL+1)); printf '  %sBAD%s  %s\n' "$RED" "$OFF" "$1"
        printf '        exit %s, output:\n' "$RC"
        sed 's/^/        | /' "$OUT" | tail -10; }

# A fresh throwaway copy of every *.sh per case: a shared fixture would let one
# case's edit explain the next case's result.
fixture() {
  local d; d="$(mktemp -d "$TMPROOT/fx.XXXXXX")"
  ( cd "$SRC" && find . -name '*.sh' -not -path './.git/*' -print0 \
      | tar --null -cf - -T - ) | ( cd "$d" && tar -xf - )
  echo "$d"
}

run_engine() {
  # `expect_*` cases feed the engine trees it must REJECT, so a non-zero exit is
  # expected here; capture it in an `if` or the substitution's status would
  # abort the run under an inherited `set -e`.
  if python3 "$ENGINE" "$1" >"$OUT" 2>&1; then
    RC=0
  else
    RC=$?
  fi
}

expect_clean() { # expect_clean <name> <tree>
  run_engine "$2"
  if [ "$RC" -eq 0 ] && grep -q '0 finding(s)' "$OUT"; then ok "$1"
  else bad "$1 (wanted a clean scan)"; fi
}

expect_names() { # expect_names <name> <tree> <relpath:line>
  run_engine "$2"
  if [ "$RC" -ne 0 ] && grep -qF "$3:" "$OUT"; then ok "$1 — named $3"
  else bad "$1 (wanted a finding at $3)"; fi
}

echo "--- self-check: the detector is proven both ways"

# --- 1. every *.sh in the tree is scanned, not just full-cycle.sh -----------
run_engine "$SRC"
want="$(cd "$SRC" && find . -name '*.sh' -not -path './.git/*' \
  -not -path '*/node_modules/*' -not -path '*/__pycache__/*' \
  -not -path '*/.venv/*' -not -path '*/venv/*' | wc -l | tr -d ' ')"
got="$(sed -n 's/.*audit: \([0-9]\+\) shell files scanned.*/\1/p' "$OUT")"
if [ -n "$got" ] && [ "$got" = "$want" ]; then
  ok "the audit covers every *.sh ($got files)"
else
  bad "the audit scanned ${got:-<nothing>} of $want shell files"
fi

# --- 2. the unmodified tree is clean ---------------------------------------
d="$(fixture)"; expect_clean "the tree passes unmodified" "$d"; rm -rf "$d"

# --- 3. the incident itself: a possessive re-inserted into the phase-6 body -
# The plant goes on the line after the phase-6 opener, i.e. inside the body by
# construction, and the case expects the finding at the OPENER's line.
d="$(fixture)"
line="$(python3 - "$d/e2e-testing/full-cycle.sh" <<'PY'
import sys
p = sys.argv[1]
lines = open(p, encoding="utf-8").read().split("\n")
start = next(i for i, l in enumerate(lines) if l.startswith("phase_pipeline() {"))
op = next(i for i in range(start, len(lines)) if "bash -c '" in lines[i])
lines.insert(op + 1, "    # the cycle's own unpause, worded the way it used to be")
open(p, "w", encoding="utf-8").write("\n".join(lines))
print(op + 1)
PY
)"
if [ -z "$line" ]; then
  bad "possessive in the phase-6 body (the plant did not apply — anchor gone)"
else
  # the point of the guard: bash -n is blind to this
  if bash -n "$d/e2e-testing/full-cycle.sh" 2>/dev/null; then
    echo "         (bash -n still passes on the broken file — that is the bug)"
  else
    bad "possessive in the phase-6 body (the plant also broke bash -n; it should not)"
  fi
  expect_names "a possessive inside the phase-6 body is named at its opener" \
    "$d" "e2e-testing/full-cycle.sh:$line"
fi
rm -rf "$d"

# --- 4. prose after the closing quote, the other half of the signature ------
d="$(fixture)"
line="$(python3 - "$d/e2e-testing/full-cycle.sh" <<'PY'
import sys
p = sys.argv[1]
t = open(p, encoding="utf-8").read()
needle = "grocery_semantic_serve >/dev/null 2>&1'\n"
if t.count(needle) != 1:
    raise SystemExit("anchor matched %d times" % t.count(needle))
t = t.replace(needle, "grocery_semantic_serve >/dev/null 2>&1' and wait\n")
lines = t.split("\n")
start = next(i for i, l in enumerate(lines) if l.startswith("phase_pipeline() {"))
op = next(i for i in range(start, len(lines)) if "bash -c '" in lines[i])
open(p, "w", encoding="utf-8").write(t)
print(op + 1)
PY
)"
if [ -z "$line" ]; then
  bad "prose after the closing quote (the plant did not apply — anchor gone)"
else
  expect_names "prose after the closing quote is named at the body's opener" \
    "$d" "e2e-testing/full-cycle.sh:$line"
fi
rm -rf "$d"

# --- 5. a body inside "$( … )" is NOT a blind spot -------------------------
# A body handed to `docker exec … sh -c '…'` inside a command substitution has
# REAL single quotes — the outer double quotes stop at the `$(`, so the body's
# quotes are the shell's own — and an apostrophe in there drops commands exactly
# the same way. This case used to plant into the retention-guard invocation at
# phase 8b, which became 8a-vii's dags/tests battery (t_9f0a2072) and took the
# anchor with it. It now writes its own fixture: a self-check that only works
# while a caller looks a particular way is testing the caller, and it fails as
# `BAD` on an unrelated edit.
d="$(fixture)"
cat > "$d/e2e-testing/zz-subshell-body.sh" <<'FIXTURE'
#!/usr/bin/env bash
out="$(docker exec c sh -c '
    echo one
    echo two')"
printf '%s\n' "$out"
FIXTURE
line="$(python3 - "$d/e2e-testing/zz-subshell-body.sh" <<'PY'
import sys
p = sys.argv[1]
lines = open(p, encoding="utf-8").read().split("\n")
op = next(i for i, l in enumerate(lines) if "sh -c '" in l)
lines.insert(op + 1, "    # the operator's own note")
open(p, "w", encoding="utf-8").write("\n".join(lines))
print(op + 1)
PY
)"
if [ -z "$line" ]; then
  bad "possessive inside \"\$( … )\" (the plant did not apply — anchor gone)"
else
  expect_names "a possessive inside \"\$( … sh -c '…')\" is named" \
    "$d" "e2e-testing/zz-subshell-body.sh:$line"
fi
rm -rf "$d"

# --- 6. the false positive the card names stays quiet ----------------------
# scripts/superset-secret-key.sh builds an `err "… sh -c '…'"` message: the
# apostrophes are inside a DOUBLE-quoted string, so they break nothing. The
# detector must skip it even with another possessive planted in it.
d="$(fixture)"
python3 - "$d/scripts/superset-secret-key.sh" <<'PY'
import sys
p = sys.argv[1]
t = open(p, encoding="utf-8").read()
needle = "err \"    docker exec $CONTAINER sh -c 'superset set-database-uri"
if t.count(needle) != 1:
    raise SystemExit("anchor matched %d times" % t.count(needle))
t = t.replace(needle, "err \"    the operator's command: sh -c 'superset set-database-uri")
open(p, "w", encoding="utf-8").write(t)
PY
if [ $? -ne 0 ]; then
  bad "apostrophe inside an err \"…\" message (the plant did not apply — anchor gone)"
else
  expect_clean "an apostrophe inside a double-quoted err \"…\" message stays quiet" "$d"
fi
rm -rf "$d"

# --- 7. legitimate separators after the closing quote stay quiet -----------
d="$(fixture)"
cat > "$d/e2e-testing/zz-continuations.sh" <<'FIXTURE'
#!/usr/bin/env bash
docker exec c bash -c 'true' | cat
docker exec c bash -c 'true' && ok
docker exec c bash -c 'true' || true
docker exec c bash -c 'true' 2>/dev/null
docker exec c bash -c 'true'
x=$(docker exec c bash -c 'true' 2>&1)
if docker exec c bash -c 'true'; then :; fi
FIXTURE
if ! bash -n "$d/e2e-testing/zz-continuations.sh"; then
  bad "legitimate separators (the fixture itself is not valid shell)"
else
  expect_clean "|, &&, ||, 2>, EOL and ) are all legitimate after the quote" "$d"
fi
rm -rf "$d"

# --- 8. heredoc noise must not blind the scanner ---------------------------
# A heredoc body is text, not code: an odd number of apostrophes in one must not
# leave the scanner inside a quote string, hiding a real opener later in the file.
d="$(fixture)"
cat > "$d/e2e-testing/zz-heredoc-noise.sh" <<'FIXTURE'
#!/usr/bin/env bash
cat <<'TEXT'
the cycle's own run, the operator's note; don't touch this
TEXT
docker exec c bash -c '
  echo one company's flag'
FIXTURE
line="$(grep -n "bash -c '" "$d/e2e-testing/zz-heredoc-noise.sh" | cut -d: -f1)"
expect_names "a heredoc full of apostrophes does not hide a later broken body" \
  "$d" "e2e-testing/zz-heredoc-noise.sh:$line"
rm -rf "$d"

echo
if [ "$FAIL" = 0 ]; then
  printf 'HARNESS QUOTING GUARD: PASS (%d self-check cases)\n' "$PASS"
  exit 0
else
  printf 'HARNESS QUOTING GUARD: FAIL (%d of %d self-check cases failed)\n' \
    "$FAIL" "$((PASS+FAIL))"
  exit 1
fi
