#!/usr/bin/env bash
# Offline guard: the published Superset admin pair must be dead in EVERY consumer
# that logs in (kanban t_3431ab85).
#
# WHY THIS EXISTS
#
# `generate-secrets.sh` rotates `SUPERSET_ADMIN_PASSWORD` into `global.env` on every
# fresh install, and `superset-init` creates the admin user with it. Three families
# of consumer still authenticated with the published `admin` pair and NOTHING in the
# tree failed on any of them (t_f1603425 measured all three on the first fresh
# sandbox, pr-1/140):
#
#   * `superset/create_{grocery_ops,missing,data_quality,support_ops,pipeline_health}_dashboard.py`
#     — module-level USERNAME/PASSWORD literals: `superset-setup` exited 1 and 0 of
#     10+ dashboards were seeded;
#   * `superset/verify_dashboard_charts.py` — `--password` defaulted to the literal:
#     the chart-data gate answered 401 and `verify_seed.sh` went red;
#   * `e2e-testing/dom-scan.js` — `env.SUPERSET_PASSWORD || '<published>'`: the DOM
#     gate could not log in and reported a platform failure.
#
# `test-edw-python-credential.sh` does NOT cover this class and never could: its
# rules are about the EDW (libpq) credential, and its part 4d deliberately kept a
# bare `PASSWORD = "<published>"` clean as a negative control — right when the seed
# could assume `admin`, wrong now that every fresh install rotates it. This suite is
# the assertion for the SUPERSET ADMIN credential, and part 4d's comment now points
# here instead of claiming that shape has no policy.
#
# WHAT THIS FILE PINS
#
#   part 1  the shipped tree passes, and the set of login consumers it judged is
#           EXACTLY the expected seven, by name (a new consumer, or one the scan
#           stopped seeing, is a red — a coverage count that cannot collapse
#           silently);
#   part 2  the cardinal red control: a throwaway copy with the pre-fix
#           module-level pair re-introduced into a seed script FAILS and is named
#           at its line. A guard that always exits 0 fails here;
#   part 3  one red control per rule (argparse default, an env read with a literal
#           fallback — the positional `get(KEY, "<literal>")` form, the `or
#           "<literal>"` form, and the `default="<literal>"` keyword form — a
#           function-parameter default, a literal inside the login payload, a
#           module-local `admin_password()` that returns the literal, and a login
#           whose password comes from nowhere), so a rule that stops firing is
#           caught even while the others still do;
#   part 4  the shapes that must stay CLEAN (env-with-no-default, stdin, an
#           explicit parameter, an EMPTY default, and the required-variable
#           `os.environ["SUPERSET_ADMIN_PASSWORD"]` subscript — directly and inside
#           a module-local helper) and two vacuous-pass guards: `--only` matching
#           nothing and a tree with no `superset/` are exit 2, not a pass; part 4b
#           proves the coverage count follows the TREE (one consumer taken off the
#           login path drops it, a new one raises it), so part 1's "exactly the
#           eight expected" assertion has teeth;
#   part 5  `e2e-testing/dom-scan.js`: no password fallback (static, with its own
#           red control naming the line), and the harness REFUSES with exit 3
#           naming SUPERSET_PASSWORD when the variable is absent (behavioural,
#           node >= 22 per e2e-testing/README.md — the refusal path itself needs
#           no WebSocket; skipped loudly, never silently, when node is absent).
#
# No database, no docker, no network: everything runs on throwaway copies under
# $TMPDIR. Exit 0 = every assertion holds, 1 = at least one does not, 2 = bad usage.
#
# usage: bash test-superset-login-credential.sh [--root <tree>] [--verbose]
#   --root     scan a different tree (default: the tree this file lives in)
#   --verbose  print the per-consumer report the engine produced
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
VERBOSE=0
while [ "$#" -gt 0 ]; do
    case "$1" in
        --root)      ROOT="$(cd "${2:?--root needs a path}" && pwd)"; shift 2 ;;
        --verbose|-v) VERBOSE=1; shift ;;
        *)           echo "test-superset-login-credential: unknown argument: $1" >&2; exit 2 ;;
    esac
done

ENGINE="$ROOT/e2e-testing/lib/audit_superset_logins.py"
DOMSCAN="$ROOT/e2e-testing/dom-scan.js"
[ -f "$ENGINE" ]  || { echo "test-superset-login-credential: missing $ENGINE" >&2; exit 2; }
[ -f "$DOMSCAN" ] || { echo "test-superset-login-credential: missing $DOMSCAN" >&2; exit 2; }

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0; SKIPS=0
check() {  # check <label> <0|1>
    CHECKS=$((CHECKS + 1))
    if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
skip() {   # skip <label> — visible in the verdict, never a silent pass
    SKIPS=$((SKIPS + 1)); echo "  SKIP $1"
}
# has <haystack> <needle> -> 0 when the needle is in the text. A here-string, not
# `printf | grep -q`: under pipefail grep's early exit kills the writer and the
# pipeline reports 141 for a match.
has() { grep -qF -- "$2" <<< "$1"; }

# run_engine <tree> [engine args...] -> sets OUT and RC. The capture is wrapped in
# an `if` so a non-zero rc (the expected outcome of every red control) cannot abort
# an INHERITED `bash -e`: GitHub runs a workflow `run:` body that way.
OUT=""; RC=0
run_engine() {
    local tree="$1"; shift
    if OUT="$(python3 "$ENGINE" --root "$tree" "$@" 2>&1)"; then RC=0; else RC=$?; fi
}

echo "=== Superset login credential guard (t_3431ab85)"
echo "tree: $ROOT"

# The consumers this suite exists to cover, by name. The list is the contract: the
# engine's own count is compared against it in part 1, so adding a login consumer
# without updating this list is a red rather than a wider green.
EXPECTED=(
    superset/_superset_dataset_metadata.py
    superset/create_data_quality_dashboard.py
    superset/create_grocery_ops_dashboard.py
    superset/create_missing_dashboards.py
    superset/create_support_ops_dashboard.py
    superset/create_pipeline_health_dashboard.py
    superset/setup.py
    superset/verify_dashboard_charts.py
)

# --- part 1: the shipped tree, and the coverage set --------------------------
echo
echo "--- part 1: the shipped tree passes, and it judged every consumer"
run_engine "$ROOT"
check "the tree passes (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
if [ "$RC" != 0 ]; then
    echo "--- findings:"
    grep -E '^superset/' <<< "$OUT"
fi
has "$OUT" "audit_superset_logins: PASS ${#EXPECTED[@]} login consumer(s) under superset/" \
    && check "the pass line states the coverage (${#EXPECTED[@]} consumers)" 0 \
    || check "the pass line states the coverage (${#EXPECTED[@]} consumers): $OUT" 1
[ "$VERBOSE" = 1 ] && { echo "--- engine report:"; sed 's/^/    /' <<< "$OUT"; }

run_engine "$ROOT" --list-files
check "the per-consumer report runs (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
SCANNED="$(sed -n 's/^ *\(superset\/[^:]*\.py\):.*/\1/p' <<< "$OUT" | LC_ALL=C sort)"
EXPECTED_SORTED="$(printf '%s\n' "${EXPECTED[@]}" | LC_ALL=C sort)"
if [ "$SCANNED" = "$EXPECTED_SORTED" ]; then
    check "the judged set is exactly the ${#EXPECTED[@]} expected consumers" 0
else
    check "the judged set is exactly the ${#EXPECTED[@]} expected consumers" 1
    echo "--- judged:";    sed 's/^/    /' <<< "$SCANNED"
    echo "--- expected:";  sed 's/^/    /' <<< "$EXPECTED_SORTED"
fi
for name in "${EXPECTED[@]}"; do
    has "$SCANNED" "$name" \
        && check "covered by name: $name" 0 \
        || check "covered by name: $name" 1
done
# The seed scripts are the create_*.py writers plus setup.py; the chart gate is the
# one verify_seed.sh calls bare. Same eight, named individually above, but the
# point is stated in the file that a reader will open when this goes red.

# --- part 2: the pre-fix shape must FAIL, named at its line ------------------
echo
echo "--- part 2: the pre-fix shape in a copy must FAIL (red control)"
mkdir -p "$WORK/tree"
cp -a "$ROOT/superset" "$WORK/tree/"
TARGET="$WORK/tree/superset/create_grocery_ops_dashboard.py"
[ -f "$TARGET" ] || { echo "test-superset-login-credential: copy is missing $TARGET" >&2; exit 2; }
# The exact pre-fix shape from c4f9545's parent: a module-level pair, and a login
# helper whose password parameter defaults to the module constant.
cat >> "$TARGET" <<'EOS'


# red control fixture (t_3431ab85) — the shape c4f9545 removed
USERNAME = "admin"
PASSWORD = "admin"


def legacy_get_token(url, username=USERNAME, password=PASSWORD):
    return requests.post(url + "/api/v1/security/login",
                         json={"username": username, "password": password})
EOS
PWLINE="$(grep -n '^PASSWORD = ' "$TARGET" | tail -1 | cut -d: -f1)"
DEFLINE="$(grep -n 'password=PASSWORD' "$TARGET" | tail -1 | cut -d: -f1)"
run_engine "$WORK/tree"
check "pre-fix shape: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/create_grocery_ops_dashboard.py:$PWLINE: login-password-literal" \
    && check "pre-fix shape: named at create_grocery_ops_dashboard.py:$PWLINE (login-password-literal)" 0 \
    || check "pre-fix shape: named at create_grocery_ops_dashboard.py:$PWLINE" 1
has "$OUT" "superset/create_grocery_ops_dashboard.py:$DEFLINE: login-password-default" \
    && check "pre-fix shape: the parameter default is named at $DEFLINE" 0 \
    || check "pre-fix shape: the parameter default is named at $DEFLINE" 1
has "$OUT" "its owner is superset/setup.py" \
    && check "pre-fix shape: the failure names the credential's owner" 0 \
    || check "pre-fix shape: the failure names the credential's owner" 1
has "$OUT" "in 1 of 8 login consumer(s)" \
    && check "pre-fix shape: the finding is scoped to the one mutated file (1 of 8)" 0 \
    || check "pre-fix shape: the finding is scoped to the one mutated file" 1

# --- part 3: one red control per rule ---------------------------------------
echo
echo "--- part 3: each rule still fires"
SEED="$WORK/tree/superset/create_missing_dashboards.py"
CHECK_GATE="$WORK/tree/superset/verify_dashboard_charts.py"

# 3a. an argparse default that is the published literal.
cat >> "$SEED" <<'EOS'


def legacy_parser():
    parser = argparse.ArgumentParser()
    parser.add_argument("--password", default="admin")
    return parser
EOS
ARGLINE="$(grep -n 'add_argument("--password", default="admin")' "$SEED" | tail -1 | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/create_missing_dashboards.py'
has "$OUT" "superset/create_missing_dashboards.py:$ARGLINE: login-password-default" \
    && check "argparse --password default: named at $ARGLINE (login-password-default)" 0 \
    || check "argparse --password default: named at $ARGLINE: $OUT" 1

# 3b. an environment read whose fallback is the published literal.
cat >> "$CHECK_GATE" <<'EOS'


def legacy_password():
    return os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
EOS
ENVLINE="$(grep -n 'SUPERSET_ADMIN_PASSWORD", "admin"' "$CHECK_GATE" | tail -1 | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/verify_dashboard_charts.py'
has "$OUT" "superset/verify_dashboard_charts.py:$ENVLINE: login-published-fallback" \
    && check "env read with a published fallback: named at $ENVLINE (login-published-fallback)" 0 \
    || check "env read with a published fallback: named at $ENVLINE: $OUT" 1

# 3b-2. the same fallback written with `or` — the Python twin of the JS
# `env.SUPERSET_PASSWORD || '<literal>'` defect this card fixes.
cat > "$WORK/tree/superset/or_fallback.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ.get("SUPERSET_ADMIN_PASSWORD") or "admin"
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
ORLINE="$(grep -n ' or "admin"' "$WORK/tree/superset/or_fallback.py" | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/or_fallback.py'
check "env read with an 'or' literal fallback: FAILS (rc=$RC)" \
    "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/or_fallback.py:$ORLINE: login-published-fallback" \
    && check "'or' fallback: named at $ORLINE (login-published-fallback)" 0 \
    || check "'or' fallback: named at $ORLINE: $OUT" 1

# 3b-3. the same env fallback passed as the KEYWORD `default=` — `os.environ.get`
# and `os.getenv` accept it, and it carries the identical published literal.
cat > "$WORK/tree/superset/env_kw_default.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ.get("SUPERSET_ADMIN_PASSWORD", default="admin")
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})


def login_env(base):
    pw = os.getenv("SUPERSET_ADMIN_PASSWORD", default="admin")
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
KWLINE1="$(grep -n 'os.environ.get("SUPERSET_ADMIN_PASSWORD", default="admin")' \
    "$WORK/tree/superset/env_kw_default.py" | cut -d: -f1)"
KWLINE2="$(grep -n 'os.getenv("SUPERSET_ADMIN_PASSWORD", default="admin")' \
    "$WORK/tree/superset/env_kw_default.py" | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/env_kw_default.py'
check "env read with a keyword default= literal: FAILS (rc=$RC)" \
    "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/env_kw_default.py:$KWLINE1: login-published-fallback" \
    && check "keyword default= on environ.get: named at $KWLINE1 (login-published-fallback)" 0 \
    || check "keyword default= on environ.get: named at $KWLINE1: $OUT" 1
has "$OUT" "superset/env_kw_default.py:$KWLINE2: login-published-fallback" \
    && check "keyword default= on os.getenv: named at $KWLINE2 (login-published-fallback)" 0 \
    || check "keyword default= on os.getenv: named at $KWLINE2: $OUT" 1

# 3c. a literal written straight into the login payload.
cat > "$WORK/tree/superset/leak_inline.py" <<'EOS'
import requests


def login(base):
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": "admin"})
EOS
INLINE="$(grep -n '"password": "admin"' "$WORK/tree/superset/leak_inline.py" | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/leak_inline.py'
check "inline literal payload: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/leak_inline.py:$INLINE: login-password-literal" \
    && check "inline literal payload: named at $INLINE (login-password-literal)" 0 \
    || check "inline literal payload: named at $INLINE: $OUT" 1

# 3d. a login whose password comes from nowhere identifiable: no literal, no env
# read, no stdin flag, no owner helper, not a parameter of the logging-in function.
cat > "$WORK/tree/superset/leak_source.py" <<'EOS'
import requests


def _secret():
    return "value-read-from-somewhere-else"


def login(base):
    pw = _secret()
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
SOURCELINE="$(grep -n 'return requests.post' "$WORK/tree/superset/leak_source.py" | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/leak_source.py'
check "unresolvable credential source: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/leak_source.py:$SOURCELINE: login-credential-source" \
    && check "unresolvable credential source: named at $SOURCELINE (login-credential-source)" 0 \
    || check "unresolvable credential source: named at $SOURCELINE: $OUT" 1
# …and ONLY that rule: a control that also trips the literal rules would stop
# covering rule 4 the day the literal rules changed.
SOURCE_ONLY="$(grep -c '^superset/leak_source.py:' <<< "$OUT")"
check "unresolvable credential source: exactly one finding for the file (got ${SOURCE_ONLY:-0})" \
    "$([ "${SOURCE_ONLY:-0}" = 1 ] && echo 0 || echo 1)"

# 3e. a module-local helper that carries the owner's NAME but returns the published
# literal: rule 4 must not accept `admin_password()` as a credential source.
cat > "$WORK/tree/superset/local_helper.py" <<'EOS'
import requests


def admin_password():
    return "admin"


def login(base):
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": admin_password()})
EOS
HELPERLINE="$(grep -n 'return "admin"' "$WORK/tree/superset/local_helper.py" | cut -d: -f1)"
run_engine "$WORK/tree" --only 'superset/local_helper.py'
check "module-local admin_password() returning a literal: FAILS (rc=$RC)" \
    "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "superset/local_helper.py:$HELPERLINE: login-credential-source" \
    && check "local literal helper: named at $HELPERLINE (login-credential-source)" 0 \
    || check "local literal helper: named at $HELPERLINE: $OUT" 1

# --- part 4: the shapes that must stay clean, and the vacuous-pass guards ----
echo
echo "--- part 4: the resolving shapes stay clean; nothing-to-scan is exit 2"
CLEANDIR="$WORK/clean"
mkdir -p "$CLEANDIR/superset"
# (i) the environment with NO default — the shape every consumer now uses.
cat > "$CLEANDIR/superset/env_no_default.py" <<'EOS'
import os

import requests


def admin_password():
    value = os.environ.get("SUPERSET_ADMIN_PASSWORD")
    if not value:
        raise SystemExit("SUPERSET_ADMIN_PASSWORD is not set")
    return value


def login(base):
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": admin_password()})
EOS
# (ii) stdin + an explicit parameter — verify_dashboard_charts.py's shape.
cat > "$CLEANDIR/superset/stdin_parameter.py" <<'EOS'
import sys

import requests


def login(base, user, pw):
    return requests.post(base + "/api/v1/security/login",
                         json={"username": user, "password": pw})


def main():
    pw = sys.stdin.readline().rstrip("\n")
    return login("http://superset:8088", "admin", pw)
EOS
# (iii) an EMPTY literal is not a credential: `getenv(KEY, "")` + a refusal is the
# template shape (and the one edw.py renders), so it must not fire.
cat > "$CLEANDIR/superset/empty_default.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ.get("SUPERSET_ADMIN_PASSWORD", "")
    if not pw:
        raise SystemExit("SUPERSET_ADMIN_PASSWORD is not set")
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
# (iv) an EMPTY literal after `or` is not a credential either.
cat > "$CLEANDIR/superset/empty_or_default.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ.get("SUPERSET_ADMIN_PASSWORD") or ""
    if not pw:
        raise SystemExit("SUPERSET_ADMIN_PASSWORD is not set")
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
# (v) the required-variable subscript — `os.environ["SUPERSET_ADMIN_PASSWORD"]`
# raises when the variable is absent; it is an env read, not a missing source.
cat > "$CLEANDIR/superset/subscript_read.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ["SUPERSET_ADMIN_PASSWORD"]
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
# (vi) the same subscript inside a module-local `admin_password()` helper.
cat > "$CLEANDIR/superset/subscript_helper.py" <<'EOS'
import os

import requests


def admin_password():
    return os.environ["SUPERSET_ADMIN_PASSWORD"]


def login(base):
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": admin_password()})
EOS
run_engine "$CLEANDIR"
check "env-with-no-default, stdin/explicit, empty-default and subscript shapes pass (rc=$RC)" \
    "$([ "$RC" = 0 ] && echo 0 || echo 1)"
has "$OUT" "PASS 6 login consumer(s)" \
    && check "…and all six were actually judged (6 consumers)" 0 \
    || check "…and all six were actually judged (6 consumers): $OUT" 1

# --only that matches nothing must be an error, not a vacuous pass: a typo in this
# file would otherwise turn one of the red controls above green forever.
run_engine "$ROOT" --only 'superset/does_not_exist.py'
check "--only with a path that is not scanned is exit 2, not a pass (rc=$RC)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"

mkdir -p "$WORK/empty"
run_engine "$WORK/empty"
check "a tree with no superset/ is exit 2, not a pass (rc=$RC)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# A superset/ that carries no login consumer is also nothing to judge.
mkdir -p "$WORK/nologin/superset"
printf 'NAME = "not a login"\n' > "$WORK/nologin/superset/thing.py"
run_engine "$WORK/nologin"
check "a superset/ with no login consumer is exit 2, not a pass (rc=$RC)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# ...and the coverage is measured from the TREE, not from a list in this file: one
# consumer taken off the login path must drop the count, and a new one must raise
# it. This is what makes part 1's "exactly the eight expected" assertion teeth
# rather than a restatement of the suite's own array.
echo
echo "--- part 4b: the coverage count follows the tree"
mkdir -p "$WORK/coverage"
cp -a "$ROOT/superset" "$WORK/coverage/"
# (i) take one consumer off the login path (no POST to the endpoint any more).
sed -i 's|/api/v1/security/login|/api/v1/security/session-info|' \
    "$WORK/coverage/superset/create_support_ops_dashboard.py"
# (ii) add one that resolves correctly, so the count must end at 8 (7 + 1).
cat > "$WORK/coverage/superset/new_consumer.py" <<'EOS'
import os

import requests


def login(base):
    pw = os.environ.get("SUPERSET_ADMIN_PASSWORD")
    if not pw:
        raise SystemExit("SUPERSET_ADMIN_PASSWORD is not set")
    return requests.post(base + "/api/v1/security/login",
                         json={"username": "admin", "password": pw})
EOS
run_engine "$WORK/coverage" --list-files
check "the doctored tree passes (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
has "$OUT" "PASS 8 login consumer(s)" \
    && check "…one removed + one added still judges 8 (the count follows the tree)" 0 \
    || check "…one removed + one added still judges 8 (the count follows the tree): $OUT" 1
has "$OUT" 'superset/new_consumer.py' \
    && check "…the new consumer is judged" 0 \
    || check "…the new consumer is judged" 1
has "$OUT" 'superset/create_support_ops_dashboard.py' \
    && check "…the one taken off the login path is no longer judged" 1 \
    || check "…the one taken off the login path is no longer judged" 0

# --- part 5: e2e-testing/dom-scan.js ----------------------------------------
echo
echo "--- part 5: the DOM gate refuses instead of falling back"
# There is no JS parser in the standard library, and the shape is ONE expression,
# so this half is a line rule — with its own red control, which is what proves the
# rule can fire at all.
js_fallbacks() {  # js_fallbacks <file> -> matching lines, rc 1 when there are any
    grep -niE \
        -e "(password|passwd|pwd|pass)[A-Za-z0-9_]*[[:space:]]*(\\|\\||\\?\\?)[[:space:]]*['\"\`]" \
        -e "(const|let|var)[[:space:]]+[A-Za-z0-9_]*(password|passwd|pwd)[A-Za-z0-9_]*[[:space:]]*=[[:space:]]*['\"\`]" \
        -- "$1" 2>/dev/null
}
if FOUND="$(js_fallbacks "$DOMSCAN")"; then
    check "dom-scan.js carries no password fallback" 1
    echo "--- fallback lines:"; sed 's/^/    /' <<< "$FOUND"
else
    check "dom-scan.js carries no password fallback" 0
fi
if grep -qF 'SUPERSET_PASSWORD is not set' "$DOMSCAN"; then
    check "the refusal names SUPERSET_PASSWORD" 0
else
    check "the refusal names SUPERSET_PASSWORD" 1
fi
if grep -qF 'process.exit(EXIT_HARNESS)' "$DOMSCAN"; then
    check "the refusal uses the harness exit code (3)" 0
else
    check "the refusal uses the harness exit code (3)" 1
fi
# The exit CODE itself is asserted behaviourally below, not from the source.

JSDIR="$WORK/js"
mkdir -p "$JSDIR"
cp "$DOMSCAN" "$JSDIR/dom-scan.js"
# The exact pre-fix expression (56b9b9f's parent): a password-env read coalescing
# to the published literal.
if python3 - "$JSDIR/dom-scan.js" <<'PY'
import sys
path = sys.argv[1]
src = open(path, encoding="utf-8").read()
needle = "  const pw = env.SUPERSET_PASSWORD;"
if needle not in src:
    raise SystemExit("the shipped refusal no longer reads env.SUPERSET_PASSWORD")
src = src.replace(needle, "  const pw = env.SUPERSET_PASSWORD || 'admin';", 1)
open(path, "w", encoding="utf-8").write(src)
PY
then
    check "the JS red-control fixture was applied" 0
else
    check "the JS red-control fixture was applied" 1
fi
JS_LINE="$(js_fallbacks "$JSDIR/dom-scan.js" | tail -1 | cut -d: -f1)"
if [ -n "$JS_LINE" ]; then
    check "pre-fix JS fallback: named at dom-scan.js:$JS_LINE (red control fires)" 0
else
    check "pre-fix JS fallback: named at its line (red control fires)" 1
fi

# Behavioural: with SUPERSET_PASSWORD absent the harness must refuse BEFORE any
# network or browser work, with exit 3 and a message naming the variable. A scan
# that just proceeds with the published literal is exactly what pr-1/140 measured.
if command -v node >/dev/null 2>&1; then
    if OUT="$(env -u SUPERSET_PASSWORD -u SUPERSET_USER node "$DOMSCAN" 127.0.0.1 2>&1)"; then
        RC=0
    else
        RC=$?
    fi
    check "dom-scan.js refuses with exit 3 when SUPERSET_PASSWORD is unset (rc=$RC)" \
        "$([ "$RC" = 3 ] && echo 0 || echo 1)"
    has "$OUT" 'SUPERSET_PASSWORD is not set' \
        && check "…and the refusal names SUPERSET_PASSWORD" 0 \
        || check "…and the refusal names SUPERSET_PASSWORD: $OUT" 1
    # A mutated copy that puts the fallback back must NOT refuse: that is what
    # makes the exit-3 assertion above evidence rather than a constant.
    if OUT="$(env -u SUPERSET_PASSWORD -u SUPERSET_USER node "$JSDIR/dom-scan.js" 127.0.0.1 2>&1)"; then RC=0; else RC=$?; fi
    has "$OUT" 'SUPERSET_PASSWORD is not set' \
        && check "…the pre-fix fallback does NOT refuse (the assertion can fail)" 1 \
        || check "…the pre-fix fallback does NOT refuse (the assertion can fail)" 0
else
    skip "dom-scan.js refusal (node is not on PATH: the behavioural half cannot run)"
fi

echo
if [ "$FAILS" = 0 ]; then
    echo "SUPERSET LOGIN CREDENTIAL TESTS: PASS ($CHECKS assertions, $SKIPS skipped)"
    exit 0
else
    echo "SUPERSET LOGIN CREDENTIAL TESTS: FAIL ($FAILS of $CHECKS assertions, $SKIPS skipped)"
    exit 1
fi
