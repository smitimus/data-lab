#!/usr/bin/env bash
# Offline test for scripts/check-edw-credential.sh and its start.sh call site
# (kanban t_f96d2f11).
#
# The defect this guards: global.env carried
#     POSTGRES_PASSWORD=postgres       # ${POSTGRES_PASSWORD} - Shared EDW password
# which compose reads as `postgres` (it strips a trailing comment) and which
# docker's env-FILE parser reads as the whole 59-byte line. Measured on test/107
# 2026-11-15: `docker run --env-file global.env` -> POSTGRES_PASSWORD len=59 ->
# "pq: password authentication failed for user postgres", while the
# comment-stripped value authenticated fine. The value was never wrong; the LINE
# meant two things.
#
# So this file pins three separate things, because each can rot alone:
#
#   part 1  the SHIPPED global.env is unambiguous — the two credential lines are
#           bare tokens, asserted on the raw bytes (not through the checker, so the
#           assertion still catches the regression if the checker is broken), plus
#           the checker agrees in --parse-only mode;
#   part 2  the checker FAILS, naming the key, for the pre-fix shape — built by
#           re-adding the trailing comment to the shipped file, so the fixture is
#           the real historical shape and not a re-typed guess. This is also the
#           red control: a checker that always exits 0 fails here;
#   part 3  the online half names the right key for each server answer, passes the
#           password by NAME (never in argv), and asks over TCP + sslmode=require
#           (pg_hba is hostssl-only, so a socket probe would prove nothing);
#   part 4  start.sh actually calls it, after the postgres readiness gate, through
#           fail_stack — the shipped bytes, not a re-typed copy;
#   part 5  the OTHER half of the same question is delegated, not re-implemented:
#           e2e-testing/test-edw-python-credential.sh AST-scans every *.py under
#           airflow/ and superset/ for a consumer that carries or re-resolves the
#           credential. This defect (a line that means two things) and that one (a
#           python literal) are different and each suite has its own red controls,
#           but a rotation asks one question — "is the EDW credential right?" — and
#           this file is the entrypoint it reaches for. The python suite keeps its
#           own entrypoint for --root/--verbose and names its own findings.
#
# Docker is stubbed: every case runs off-network, on a live slot, with no stack.
#
# usage: bash test-edw-credential.sh [--root <tree>]
# exit 0 = all assertions hold, 1 = at least one does not, 2 = bad usage
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
case "${1:-}" in
    --root) ROOT="$(cd "${2:?--root needs a path}" && pwd)" ;;
    "")     ;;
    *)      echo "test-edw-credential: unknown argument: $1" >&2; exit 2 ;;
esac

CHECK="$ROOT/scripts/check-edw-credential.sh"
START="$ROOT/start.sh"
ENVF="$ROOT/global.env"
for f in "$CHECK" "$START" "$ENVF"; do
    [ -e "$f" ] || { echo "test-edw-credential: missing $f" >&2; exit 2; }
done

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() {  # check <label> <0|1>
    CHECKS=$((CHECKS + 1))
    if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
# has <haystack> <needle> -> 0 when the needle is in the text.
# A here-string, not `printf | grep -q`: under pipefail grep's early exit kills the
# writer and the pipeline reports 141 for a match (infra pitfall 30).
has() { grep -qF -- "$2" <<< "$1"; }

echo "=== global.env EDW credential assertion"
echo "tree: $ROOT"

# --- part 1: the shipped file is unambiguous --------------------------------
echo
echo "--- part 1: the shipped global.env"
# The raw bytes, independent of the checker. A bare token has no space and no '#'.
for key in POSTGRES_USER POSTGRES_PASSWORD; do
    line="$(grep -m1 "^$key=" "$ENVF")"
    tail_txt="${line#*=}"
    if [ "$tail_txt" = "${tail_txt%%[[:space:]]*}" ] && ! has "$tail_txt" '#'; then
        check "$key is a bare token in global.env (no trailing comment/space)" 0
    else
        check "$key is a bare token in global.env (no trailing comment/space)" 1
        echo "       got: $key=<value of ${#tail_txt} bytes, contains_#=$(has "$tail_txt" '#' && echo yes || echo no)>"
    fi
done
# The rule must be written down where an operator will meet it. The committed
# template carries it inline above the two keys, but a SLOT's global.env is
# site-local and preserved byte-for-byte across a refresh, so it may not — say
# "either", and never make a slot's copy the thing that fails the suite.
if has "$(sed -n '30,60p' "$ENVF")" 'NO TRAILING COMMENT ON THESE TWO LINES' \
   || has "$(cat "$ROOT/docs/edw-credential.md" 2>/dev/null)" 'carries no trailing comment'; then
    check "the no-trailing-comment rule is documented (global.env inline or docs/edw-credential.md)" 0
else
    check "the no-trailing-comment rule is documented (global.env inline or docs/edw-credential.md)" 1
fi

OUT="$(bash "$CHECK" --env-file "$ENVF" --parse-only 2>&1)"; RC=$?
check "checker --parse-only accepts the shipped global.env (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"

# --- part 2: the pre-fix shape FAILS, and fails for the right reason ---------
echo
echo "--- part 2: the 2026-11-15 shape must FAIL (red control)"
# Re-add the trailing comment to the shipped file: the fixture is the real shape.
sed -e 's|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=postgres       # ${POSTGRES_PASSWORD} - Shared EDW password|' \
    -e 's|^POSTGRES_USER=.*|POSTGRES_USER=postgres           # ${POSTGRES_USER} - Shared EDW superuser|' \
    "$ENVF" > "$WORK/prefix.env"
OUT="$(bash "$CHECK" --env-file "$WORK/prefix.env" --parse-only 2>&1)"; RC=$?
check "pre-fix shape: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" 'POSTGRES_PASSWORD is read TWO WAYS' \
    && check "pre-fix shape: the message names POSTGRES_PASSWORD" 0 \
    || check "pre-fix shape: the message names POSTGRES_PASSWORD" 1
has "$OUT" 'contains_#=yes' \
    && check "pre-fix shape: the literal reading is reported as carrying the comment" 0 \
    || check "pre-fix shape: the literal reading is reported as carrying the comment" 1
has "$OUT" 'len=59' \
    && check "pre-fix shape: the literal password is 59 bytes (the measured value)" 0 \
    || check "pre-fix shape: the literal password is 59 bytes (the measured value)" 1
# The value itself must never be printed.
has "$OUT" 'Shared EDW password' \
    && check "pre-fix shape: the value/comment text is NOT echoed" 1 \
    || check "pre-fix shape: the value/comment text is NOT echoed" 0

# A missing key is its own failure, named.
grep -v '^POSTGRES_PASSWORD=' "$ENVF" > "$WORK/nokey.env"
OUT="$(bash "$CHECK" --env-file "$WORK/nokey.env" --parse-only 2>&1)"; RC=$?
check "missing POSTGRES_PASSWORD: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" 'does not set: POSTGRES_PASSWORD' \
    && check "missing POSTGRES_PASSWORD: named in the message" 0 \
    || check "missing POSTGRES_PASSWORD: named in the message" 1

# --- part 3: the online half, driven through a stub docker ------------------
echo
echo "--- part 3: connectivity, with a stub docker"
mkdir -p "$WORK/stub"
cat > "$WORK/stub/docker" <<'EOS'
#!/usr/bin/env bash
# STUB. Handles exactly the two calls the checker makes:
#   docker inspect -f '{{.State.Running}}' <name>
#   docker exec -e PGPASSWORD <name> psql "<conninfo>" -tAc 'select 1'
# Records argv and the PGPASSWORD it inherited (one line per call), so the test can
# prove the password travels by NAME and never in an argument.
printf '%s\n' "$*" >> "$STUB_DIR/argv.log"
printf '%s\n' "${PGPASSWORD-<unset>}" >> "$STUB_DIR/pgpassword.log"
CTR=""   # the container name is the word right after `-e PGPASSWORD`, or the last
case "$*" in
  *inspect*)
      # `docker inspect -f <fmt> <name>`: last argument
      for a in "$@"; do CTR="$a"; done
      [ "$CTR" = "postgres" ] || { echo "Error: No such object: $CTR" >&2; exit 1; }
      [ "${STUB_RUNNING:-true}" = true ] && echo true || echo false
      exit 0 ;;
  *psql*)
      case "${STUB_MODE:-ok}" in
        ok)      [ -n "${PGPASSWORD-}" ] && { echo 1; exit 0; }
                 echo 'psql: error: FATAL:  password authentication failed for user "postgres"'; exit 2 ;;
        badpw)   echo 'psql: error: connection to server at "127.0.0.1", port 5432 failed: FATAL:  password authentication failed for user "postgres"' >&2; exit 2 ;;
        badrole) echo 'psql: error: connection to server at "127.0.0.1", port 5432 failed: FATAL:  role "postgres" does not exist' >&2; exit 2 ;;
        hba)     echo 'psql: error: connection to server at "127.0.0.1", port 5432 failed: FATAL:  no pg_hba.conf entry for host "127.0.0.1", user "postgres", database "grocery", no encryption' >&2; exit 2 ;;
      esac ;;
esac
exit 0
EOS
chmod +x "$WORK/stub/docker"
export STUB_DIR="$WORK"

# A fixture whose password is a distinctive token, so "the password is not in argv"
# is a decidable question — the live value is `postgres`, which is also the role and
# the container name and therefore indistinguishable in a command line.
sed 's|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=fixture-XYZZY-9f3a|' "$ENVF" > "$WORK/good.env"

run_check() {  # run_check <mode> [env-file] -> OUT/RC
    local mode="$1" envfile="${2:-$WORK/good.env}"
    : > "$WORK/argv.log"; : > "$WORK/pgpassword.log"
    OUT="$(STUB_MODE="$mode" PATH="$WORK/stub:$PATH" bash "$CHECK" --env-file "$envfile" --container postgres --db grocery 2>&1)"; RC=$?
}

run_check ok
check "good credential: rc=0" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
has "$OUT" 'POSTGRES_PASSWORD opens "grocery"' \
    && check "good credential: reports what it proved" 0 \
    || check "good credential: reports what it proved" 1
has "$(cat "$WORK/argv.log")" 'psql' \
    && check "good credential: psql was actually invoked (not short-circuited)" 0 \
    || check "good credential: psql was actually invoked (not short-circuited)" 1
# pg_hba is hostssl-only, so the probe must be TCP + TLS; a socket probe would take
# the `local ... trust` rule and pass for ANY password.
has "$(cat "$WORK/argv.log")" 'host=127.0.0.1' \
    && check "good credential: connects over TCP (host=127.0.0.1), not the socket" 0 \
    || check "good credential: connects over TCP (host=127.0.0.1), not the socket" 1
has "$(cat "$WORK/argv.log")" 'sslmode=require' \
    && check "good credential: asks for TLS (sslmode=require)" 0 \
    || check "good credential: asks for TLS (sslmode=require)" 1
# The password must not be in an argument — only in the environment docker copies.
has "$(cat "$WORK/argv.log")" '-e PGPASSWORD' \
    && check "good credential: password passed by NAME (-e PGPASSWORD)" 0 \
    || check "good credential: password passed by NAME (-e PGPASSWORD)" 1
# The psql call is the second docker invocation; inspect runs with no PGPASSWORD set.
[ "$(tail -1 "$WORK/pgpassword.log")" = "fixture-XYZZY-9f3a" ] \
    && check "good credential: the stub inherited PGPASSWORD from the environment" 0 \
    || check "good credential: the stub inherited PGPASSWORD from the environment" 1
[ "$(head -1 "$WORK/pgpassword.log")" = "<unset>" ] \
    && check "inspect ran without the password in its environment" 0 \
    || check "inspect ran without the password in its environment" 1
has "$(cat "$WORK/argv.log")" 'fixture-XYZZY-9f3a' \
    && check "the password never appears in argv (it is in no command line)" 1 \
    || check "the password never appears in argv (it is in no command line)" 0

run_check badpw
check "wrong password: rc=1" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" 'FAIL — POSTGRES_PASSWORD does not open database' \
    && check "wrong password: names POSTGRES_PASSWORD" 0 \
    || check "wrong password: names POSTGRES_PASSWORD" 1
has "$OUT" 'password authentication failed' \
    && check "wrong password: quotes the server's answer" 0 \
    || check "wrong password: quotes the server's answer" 1

run_check badrole
check "unknown role: rc=1" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" 'FAIL — POSTGRES_USER does not open database' \
    && check "unknown role: names POSTGRES_USER (not the password)" 0 \
    || check "unknown role: names POSTGRES_USER (not the password)" 1

run_check hba
has "$OUT" 'no pg_hba.conf entry' \
    && check "hba refusal: reported as neither key (it is not a credential)" 0 \
    || check "hba refusal: reported as neither key (it is not a credential)" 1

# No container at all must be "cannot assert" (2), not "wrong credential" (1):
# conflating them would send an operator rotating a password at a stopped stack.
OUT="$(STUB_RUNNING=false PATH="$WORK/stub:$PATH" bash "$CHECK" --env-file "$ENVF" --container postgres 2>&1)"; RC=$?
check "postgres not running: rc=2 (cannot assert, not a credential verdict)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"
OUT="$(PATH="$WORK/stub:$PATH" bash "$CHECK" --env-file "$ENVF" --container no-such-ctr 2>&1)"; RC=$?
check "postgres absent: rc=2 and says so" \
    "$([ "$RC" = 2 ] && has "$OUT" 'CANNOT ASSERT' && echo 0 || echo 1)"

# --- part 4: start.sh calls it, in the right place, through fail_stack ------
echo
echo "--- part 4: the start.sh call site"
grep -qF 'check-edw-credential.sh' "$START" \
    && check "start.sh invokes the checker" 0 \
    || check "start.sh invokes the checker" 1
# ... after the postgres readiness gate, and before the next stack starts.
awk '/^if ! wait_for_postgres; then$/{seen=1} /check-edw-credential\.sh/{if (seen && !done) {print NR; done=1}}' "$START" > "$WORK/pos.txt"
[ -s "$WORK/pos.txt" ] \
    && check "start.sh invokes it AFTER the postgres readiness gate" 0 \
    || check "start.sh invokes it AFTER the postgres readiness gate" 1
verisim_line="$(grep -n '^start_or_fail verisim-grocery' "$START" | head -1 | cut -d: -f1)"
cred_line="$(grep -n 'check-edw-credential\.sh"' "$START" | head -1 | cut -d: -f1)"
[ -n "$verisim_line" ] && [ -n "$cred_line" ] && [ "$cred_line" -lt "$verisim_line" ] \
    && check "…and BEFORE the next stack starts (a failure stops the boot early)" 0 \
    || check "…and BEFORE the next stack starts (a failure stops the boot early)" 1
# The failure has to reach the shared policy, or a red credential is a warning.
grep -qF 'fail_stack "edw credential"' \
  < <(sed -n '/check-edw-credential\.sh" || CRED_RC/,/^fi$/p' "$START") \
    && check "a failing assertion goes through fail_stack (counted by --continue-on-error)" 0 \
    || check "a failing assertion goes through fail_stack (counted by --continue-on-error)" 1
bash -n "$START" && check "start.sh still parses" 0 || check "start.sh still parses" 1
bash -n "$CHECK" && check "the checker parses" 0 || check "the checker parses" 1

# --- part 5: the python half, delegated to its own suite --------------------
# Deliberately a part of THIS file and not a habit: docs/edw-credential.md,
# AGENTS.md and the skill all point a rotation at this command, and a caller who
# runs half of it gets a green line over the half nobody checked. The python
# suite is still runnable on its own (that is where --verbose/--root live and
# where a finding is named), so this part asserts its rc, its PASS line, and that
# the PASS line carries a real assertion count — an empty or short-circuited
# suite prints no count and would otherwise read as green.
echo
echo "--- part 5: the python consumers (delegated to test-edw-python-credential.sh)"
PYGUARD="$ROOT/e2e-testing/test-edw-python-credential.sh"
if [ -f "$PYGUARD" ]; then
    check "the python guard is present (e2e-testing/test-edw-python-credential.sh)" 0
    PYOUT="$(bash "$PYGUARD" --root "$ROOT" 2>&1)"; PYRC=$?
    check "the python guard passes on this tree (rc=$PYRC)" "$([ "$PYRC" = 0 ] && echo 0 || echo 1)"
    has "$PYOUT" 'EDW PYTHON CREDENTIAL TESTS: PASS' \
        && check "…and its own suite reported PASS" 0 \
        || check "…and its own suite reported PASS" 1
    PYCOUNT="$(sed -n 's/.*EDW PYTHON CREDENTIAL TESTS: PASS (\([0-9][0-9]*\) assertions).*/\1/p' <<< "$PYOUT")"
    [ -n "${PYCOUNT:-}" ] && [ "$PYCOUNT" -ge 30 ] \
        && check "…after a real assertion count (got ${PYCOUNT:-0}, floor 30)" 0 \
        || check "…after a real assertion count (got ${PYCOUNT:-0}, floor 30)" 1
    has "$PYOUT" '  BAD  ' \
        && check "…with no BAD assertion in its output" 1 \
        || check "…with no BAD assertion in its output" 0
    # A BAD line is not actionable on its own: the python suite is the thing that
    # names file:line, and this part is all an operator sees when they run the
    # command the docs give them. Echo its findings (never the whole transcript).
    if [ "$PYRC" != 0 ]; then
        grep -E '^(airflow|superset)/|FAIL|  BAD  ' <<< "$PYOUT" | sed 's/^/       /'
    fi
else
    check "the python guard is present (e2e-testing/test-edw-python-credential.sh)" 1
    check "the python guard passes on this tree" 1
    check "…and its own suite reported PASS" 1
    check "…after a real assertion count" 1
    check "…with no BAD assertion in its output" 1
fi

echo
if [ "$FAILS" = 0 ]; then echo "EDW CREDENTIAL TESTS: PASS ($CHECKS assertions)"; exit 0
else echo "EDW CREDENTIAL TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
