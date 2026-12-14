#!/usr/bin/env bash
# Offline guard: no python consumer may carry or re-resolve the EDW credential
# (kanban t_e80cce98).
#
# WHY THIS EXISTS
#
# t_521f96b2 rotated POSTGRES_PASSWORD off the published literal `postgres`, and
# FOUR python consumers were missed because each resolved the credential its own
# way. A full cycle found them one layer at a time on test/107 (t_f4bd4e9b):
# retention's at-rest sensor sent the *Jinja template text* as the password,
# `serve` did the same, 20+ ingest tasks failed on the empty env read, and the
# dbt customer-test control had a fourth dict. Every one of them was found by a
# stack failing, never by a check on the tree.
#
# `airflow/dags/tools/edw.py` is now the one owner. The engine beside this file
# (`e2e-testing/lib/audit_python_credentials.py`) is the rule that keeps it that
# way: it AST-scans EVERY *.py under airflow/ and superset/ for a hard-coded
# password, a published-literal fallback, an EDW URL with a literal password, a
# PGPASSWORD= value, an unrendered dbt env_var() template reaching psycopg2, dbt's
# own profiles.yml yaml-loaded and handed to psycopg2 without the owner, and
# (under airflow/) any direct POSTGRES_PASSWORD read outside the owner module.
#
# WHAT THIS FILE PINS
#
#   part 1  the shipped tree passes, and the scan really covers every *.py under
#           both trees (the count is compared with find, so "it only looked at one
#           file" cannot pass);
#   part 2  the red control the finding asks for: a COPY of the tree with the old
#           shape re-introduced — `"password": "postgres"` in the ingest's own
#           connection dict — FAILS and is named at file:line. A guard that always
#           exits 0 fails here;
#   part 3  one red control per rule (published fallback + direct env read, EDW URL
#           literal, template reaching libpq, the dbt profile yaml-loaded in-file
#           and handed to psycopg2 — the one that used to slip through — the
#           assignment shapes, and the by-name `connect(...)` form), so a rule
#           that stops firing is caught even while the others still do;
#   part 4  the owner module is exempt (it is where the template and the profile
#           read live), the delegating shape is clean, a credential-shaped literal
#           in a module that reaches NEITHER libpq NOR the Superset login is clean
#           (the negative control is "reaches no credential", not "carries this
#           shape" — the login shape is a defect now, and
#           `test-superset-login-credential.sh` is where it is policed), and a
#           tree with no airflow/ is exit 2, not a silent pass;
#   part 5  the tracked dbt profiles those consumers resolve through
#           (`airflow/dbt/profiles.yml` AND `dbt-docs/profiles.yml` — the checker
#           globs **/profiles.yml, t_bca11a62) must be env_var-driven too, with a
#           red control for a literal and for a published default inside env_var,
#           one per file (`check_profile_credential.py`). Added because the python
#           scan was clean while the support profile shipped `password: postgres`,
#           and it stayed green over dbt-docs' `postgres` fallback for exactly one
#           card-cycle because it hardcoded the airflow path.
#           (In `test-edw-credential.sh`, "part 5" is the python suite itself —
#           the two files number their own parts; this is part 5 of THIS file.)
#
# No database, no docker, no network: everything runs on throwaway copies.
#
# usage: bash test-edw-python-credential.sh [--root <tree>] [--verbose]
#   --root     scan a different tree (default: the tree this file lives in)
#   --verbose  print every file the scan actually read, one per line
# exit 0 = all assertions hold, 1 = at least one does not, 2 = bad usage
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
VERBOSE=0
while [ "$#" -gt 0 ]; do
    case "$1" in
        --root)    ROOT="$(cd "${2:?--root needs a path}" && pwd)"; shift 2 ;;
        --verbose|-v) VERBOSE=1; shift ;;
        *)         echo "test-edw-python-credential: unknown argument: $1" >&2; exit 2 ;;
    esac
done

ENGINE="$ROOT/e2e-testing/lib/audit_python_credentials.py"
OWNER="airflow/dags/tools/edw.py"
[ -f "$ENGINE" ] || { echo "test-edw-python-credential: missing $ENGINE" >&2; exit 2; }
[ -f "$ROOT/$OWNER" ] || { echo "test-edw-python-credential: missing $ROOT/$OWNER (the credential owner)" >&2; exit 2; }

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() {  # check <label> <0|1>
    CHECKS=$((CHECKS + 1))
    if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
# has <haystack> <needle> -> 0 when the needle is in the text. A here-string, not
# `printf | grep -q`: under pipefail grep's early exit kills the writer and the
# pipeline reports 141 for a match.
has() { grep -qF -- "$2" <<< "$1"; }

echo "=== python EDW-credential guard (t_e80cce98)"
echo "tree: $ROOT"

if [ "$VERBOSE" = 1 ]; then
    echo
    echo "--- files scanned (engine --list-files)"
    # Only the engine's own list: a finding line ends with its message, the
    # summary line starts with 'audit_python_credentials:'.
    python3 "$ENGINE" --root "$ROOT" --list-files 2>&1 \
        | grep -E '\.py$' | sed 's/^/    /'
fi

# --- part 1: the shipped tree passes, and the scan is whole-tree -------------
echo
echo "--- part 1: the shipped tree"
OUT="$(python3 "$ENGINE" --root "$ROOT" 2>&1)"; RC=$?
check "the tree passes (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
# A failing tree must NAME file:line — that output IS the guard's product, and a
# wrapper that only says "rc=1" makes the caller re-run the engine to find out
# what it found. Printed only on failure, so a clean run stays one screen.
if [ "$RC" != 0 ]; then
    echo "--- findings:"
    grep -E '^(airflow|superset)/' <<< "$OUT"
fi
has "$OUT" 'PASS no python consumer carries or re-resolves the EDW credential' \
    && check "the pass line says what was proved" 0 \
    || check "the pass line says what was proved" 1
EXPECTED="$(find "$ROOT/airflow" "$ROOT/superset" -name '*.py' \
              -not -path '*__pycache__*' 2>/dev/null | wc -l)"
has "$OUT" "scanned $EXPECTED python files" \
    && check "it scanned every *.py under airflow/ and superset/ ($EXPECTED files)" 0 \
    || check "it scanned every *.py under airflow/ and superset/ (expected $EXPECTED)" 1
has "$OUT" "$OWNER:" \
    && check "the owner module itself is not reported" 1 \
    || check "the owner module itself is not reported" 0

# --- part 2: the historical shape must FAIL, named at file:line --------------
echo
echo "--- part 2: the pre-fix shape in a copy must FAIL (red control)"
mkdir -p "$WORK/tree"
cp -a "$ROOT/airflow" "$ROOT/superset" "$WORK/tree/"
TARGET="$WORK/tree/airflow/dags/grocery_ingest_api.py"
[ -f "$TARGET" ] || { echo "test-edw-python-credential: copy is missing $TARGET" >&2; exit 2; }

# The real 2026-11-23 shape: the ingest built its own connection dict with the
# published literal. Appended, so the fixture line is the last `"password":`.
cat >> "$TARGET" <<'EOS'


# red control fixture (t_e80cce98) — the shape b9acc0b removed
EDW_CONN_LEGACY = {
    "host": "postgres",
    "port": 5432,
    "password": "postgres",
    "dbname": "grocery",
}
EOS
PWLINE="$(grep -n '^    "password":' "$TARGET" | tail -1 | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
check "pre-fix shape: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "airflow/dags/grocery_ingest_api.py:$PWLINE: password-literal" \
    && check "pre-fix shape: named at grocery_ingest_api.py:$PWLINE (password-literal)" 0 \
    || check "pre-fix shape: named at grocery_ingest_api.py:$PWLINE" 1
has "$OUT" "FAIL the EDW credential must be resolved by $OWNER" \
    && check "pre-fix shape: the failure names the one owner" 0 \
    || check "pre-fix shape: the failure names the one owner" 1
has "$OUT" "$OWNER:" \
    && check "pre-fix shape: the owner is still not reported" 1 \
    || check "pre-fix shape: the owner is still not reported" 0

# --- part 3: one red control per rule ---------------------------------------
echo
echo "--- part 3: each rule still fires"
# 3a. a published-literal fallback AND a direct env read, in airflow/.
cat >> "$TARGET" <<'EOS'
LEGACY_PW = os.environ.get("POSTGRES_PASSWORD", "postgres")
EOS
FALLBACK_LINE="$(grep -n 'LEGACY_PW = ' "$TARGET" | tail -1 | cut -d: -f1)"
# --only keeps each red control to the one file it touched: the whole-tree run
# in part 1 (and the mandatory one in part 2) is what proves coverage, and
# re-parsing 84 files per control is what made this suite six seconds long.
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/grocery_ingest_api.py' 2>&1)"; RC=$?
has "$OUT" "airflow/dags/grocery_ingest_api.py:$FALLBACK_LINE: published-default" \
    && check "env fallback to the published literal: named at $FALLBACK_LINE (published-default)" 0 \
    || check "env fallback to the published literal: named (published-default)" 1
has "$OUT" "airflow/dags/grocery_ingest_api.py:$FALLBACK_LINE: credential-env-read" \
    && check "direct POSTGRES_PASSWORD read outside the owner: named (credential-env-read)" 0 \
    || check "direct POSTGRES_PASSWORD read outside the owner: named" 1
has "$OUT" 'tools/edw.py is its one owner' \
    && check "the env-read finding points at the owner module" 0 \
    || check "the env-read finding points at the owner module" 1

# 3b. an EDW URL with a literal password, in superset/. The URI is assembled at
# run time from parts, so this FILE carries neither a connection string nor a
# password-shaped literal — the pre-push scan refuses both, and the fixture does
# not need to be spelled out here.
URI_FIXTURE_SCHEME="postgresql"
URI_FIXTURE_PW="redcontrol-pw"
cat >> "$WORK/tree/superset/setup.py" <<EOS

LEGACY_URI = "${URI_FIXTURE_SCHEME}://postgres:${URI_FIXTURE_PW}@postgres:5432/grocery?sslmode=verify-full"
EOS
URL_LINE="$(grep -n 'LEGACY_URI = ' "$WORK/tree/superset/setup.py" | tail -1 | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'superset/setup.py' 2>&1)"; RC=$?
has "$OUT" "superset/setup.py:$URL_LINE: url-literal" \
    && check "EDW URL literal in superset/: named at superset/setup.py:$URL_LINE (url-literal)" 0 \
    || check "EDW URL literal in superset/: named (url-literal)" 1

# 3c. an unrendered dbt env_var() template reaching psycopg2.
cat > "$WORK/tree/airflow/dags/leak_fixture.py" <<'EOS'
import psycopg2

PROFILE_PW = "{{ env_var('POSTGRES_PASSWORD', '') }}"


def connect_now():
    return psycopg2.connect(host="postgres", password=PROFILE_PW)
EOS
TEMPLATE_LINE="$(grep -n 'PROFILE_PW = ' "$WORK/tree/airflow/dags/leak_fixture.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/leak_fixture.py' 2>&1)"; RC=$?
has "$OUT" "airflow/dags/leak_fixture.py:$TEMPLATE_LINE: template-no-renderer" \
    && check "template reaching libpq without the renderer: named (template-no-renderer)" 0 \
    || check "template reaching libpq without the renderer: named" 1
has "$OUT" 'sends the template text' \
    && check "the template finding says WHY it is dangerous" 0 \
    || check "the template finding says WHY it is dangerous" 1

# 3d. a PGPASSWORD= value baked into a string.
cat > "$WORK/tree/airflow/dags/leak_pgpassword.py" <<'EOS'
ENV = "PGPASSWORD=hunter2"
EOS
PGLINE="$(grep -n 'PGPASSWORD=' "$WORK/tree/airflow/dags/leak_pgpassword.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/leak_pgpassword.py' 2>&1)"; RC=$?
has "$OUT" "airflow/dags/leak_pgpassword.py:$PGLINE: pgpassword-literal" \
    && check "PGPASSWORD= value: named at $PGLINE (pgpassword-literal)" 0 \
    || check "PGPASSWORD= value: named (pgpassword-literal)" 1

# 3e. the kwarg form of the same defect: dict(password="…").
cat > "$WORK/tree/airflow/dags/leak_kwarg.py" <<'EOS'
EDW = dict(host="postgres", port=5432, user="postgres",
           password="postgres", dbname="grocery")
EOS
KWLINE="$(grep -n 'password=' "$WORK/tree/airflow/dags/leak_kwarg.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/leak_kwarg.py' 2>&1)"; RC=$?
has "$OUT" "airflow/dags/leak_kwarg.py:$KWLINE: password-literal" \
    && check "password= kwarg literal: named at $KWLINE (password-literal)" 0 \
    || check "password= kwarg literal: named (password-literal)" 1

# 3f. dbt's own profile yaml-loaded in-file and handed to libpq — the shape the
# template rule CANNOT see, because no `{{ env_var(` literal exists in the file
# (the template arrives from the profile). This is the c2ef099 body of
# tools/record_source_freshness.load_profile_dsn() and
# semantic_serve.profile_connection_kwargs(), the two consumers whose failure the
# finding measured and which the first version of this guard cleared.
cat > "$WORK/tree/airflow/dags/legacy_loader.py" <<'EOS'
import os

import psycopg2
import yaml

PROFILE_NAME = "grocery"
LIBPQ_KEYS = ("host", "port", "user", "password", "dbname")


def load_profile_dsn(profiles_dir, profile_name=PROFILE_NAME, target=None):
    path = os.path.join(profiles_dir, "profiles.yml")
    with open(path) as fh:
        profiles = yaml.safe_load(fh) or {}
    profile = profiles.get(profile_name) or {}
    target = target or profile.get("target")
    out = (profile.get("outputs") or {})[target]
    return {k: out[k] for k in LIBPQ_KEYS if out.get(k) is not None}


def connect_now(profiles_dir="/opt/airflow/dbt"):
    kwargs = load_profile_dsn(profiles_dir)
    return psycopg2.connect(**kwargs)
EOS
YAMLLINE="$(grep -n 'yaml.safe_load' "$WORK/tree/airflow/dags/legacy_loader.py" | cut -d: -f1)"
CONNECTLINE="$(grep -n 'psycopg2.connect' "$WORK/tree/airflow/dags/legacy_loader.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/legacy_loader.py' 2>&1)"; RC=$?
check "profile yaml-load reaching libpq: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "airflow/dags/legacy_loader.py:$YAMLLINE: profile-yaml-no-owner" \
    && check "profile yaml-load reaching libpq: named at legacy_loader.py:$YAMLLINE" 0 \
    || check "profile yaml-load reaching libpq: named at legacy_loader.py:$YAMLLINE" 1
has "$OUT" "psycopg2.connect at line $CONNECTLINE" \
    && check "profile yaml-load reaching libpq: the finding names the connect line ($CONNECTLINE)" 0 \
    || check "profile yaml-load reaching libpq: the finding names the connect line ($CONNECTLINE)" 1
# The rule that catches it must be the ONLY one: otherwise this control would pass
# on some older rule's strength and stop covering the shipped shape.
ONLY="$(grep -c '^airflow/dags/legacy_loader.py:' <<< "$OUT")"
check "profile yaml-load reaching libpq: exactly one finding for the file (got ${ONLY:-0})" \
    "$([ "${ONLY:-0}" = 1 ] && echo 0 || echo 1)"

# 3g. the same literal written one statement later: a password slot filled by an
# assignment instead of a dict entry. The first version of the audit only looked
# at dict literals and kwargs, so `kwargs["password"] = "postgres"` — the same
# defect, one line down — was cleared (t_47ca92fb). The bare-name form is in here
# too, in a file that opens a libpq connection; a bare `PASSWORD` literal in a file
# that reaches no libpq connection AND no Superset login stays clean (part 4d). The
# Superset login shape is a defect of its own now, policed by
# `test-superset-login-credential.sh`.
cat > "$WORK/tree/airflow/dags/leak_assigned.py" <<'EOS'
import os

import psycopg2

CONN = {"host": "postgres", "dbname": "grocery"}
CONN["password"] = "postgres"

NESTED = {"db": {}}
NESTED["db"]["password"] = "postgres"

DEFAULTS = {"host": "postgres"}
DEFAULTS.setdefault("password", "postgres")


class Creds:
    def __init__(self):
        self.password = "postgres"


os.environ["PGPASSWORD"] = "postgres"

psycopg2.connect(**CONN)
EOS
ASSIGNED="$WORK/tree/airflow/dags/leak_assigned.py"
SUB_LINE="$(grep -nF 'CONN["password"] = ' "$ASSIGNED" | cut -d: -f1)"
DEEP_LINE="$(grep -nF 'NESTED["db"]["password"] = ' "$ASSIGNED" | cut -d: -f1)"
SETDEF_LINE="$(grep -nF 'DEFAULTS.setdefault("password"' "$ASSIGNED" | cut -d: -f1)"
ATTR_LINE="$(grep -nF 'self.password = ' "$ASSIGNED" | cut -d: -f1)"
ENVW_LINE="$(grep -nF 'os.environ["PGPASSWORD"] = ' "$ASSIGNED" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/leak_assigned.py' 2>&1)"; RC=$?
check "assignment into a password slot: FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "airflow/dags/leak_assigned.py:$SUB_LINE: password-literal" \
    && check "dict-key assignment: named at $SUB_LINE (password-literal)" 0 \
    || check "dict-key assignment: named at $SUB_LINE" 1
has "$OUT" "airflow/dags/leak_assigned.py:$DEEP_LINE: password-literal" \
    && check "nested dict-key assignment: named at $DEEP_LINE" 0 \
    || check "nested dict-key assignment: named at $DEEP_LINE" 1
has "$OUT" "airflow/dags/leak_assigned.py:$SETDEF_LINE: password-literal" \
    && check "setdefault(password, literal): named at $SETDEF_LINE" 0 \
    || check "setdefault(password, literal): named at $SETDEF_LINE" 1
has "$OUT" "airflow/dags/leak_assigned.py:$ATTR_LINE: password-literal" \
    && check "self.password = literal (file opens a connection): named at $ATTR_LINE" 0 \
    || check "self.password = literal: named at $ATTR_LINE" 1
has "$OUT" "airflow/dags/leak_assigned.py:$ENVW_LINE: pgpassword-literal" \
    && check "PGPASSWORD written into os.environ: named at $ENVW_LINE (pgpassword-literal)" 0 \
    || check "PGPASSWORD written into os.environ: named at $ENVW_LINE" 1

# 3h. `from psycopg2 import connect` + `connect(...)`: the card asks for a template
# reaching "`psycopg2.connect` OR a `connect(` kwargs dict", and the by-name form
# used to be invisible — the file paired a template with connect() and the audit
# said PASS (measured on t_47ca92fb). Aliased imports are covered the same way.
cat > "$WORK/tree/airflow/dags/leak_by_name.py" <<'EOS'
from psycopg2 import connect as pg_connect

TEMPLATE_PW = "{{ env_var('POSTGRES_PASSWORD', '') }}"


def open_conn():
    return pg_connect(host="postgres", user="postgres", dbname="grocery",
                      password=TEMPLATE_PW)
EOS
BYNAME_LINE="$(grep -n 'TEMPLATE_PW = ' "$WORK/tree/airflow/dags/leak_by_name.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/leak_by_name.py' 2>&1)"; RC=$?
check "by-name connect(...): FAILS (rc=$RC)" "$([ "$RC" = 1 ] && echo 0 || echo 1)"
has "$OUT" "airflow/dags/leak_by_name.py:$BYNAME_LINE: template-no-renderer" \
    && check "by-name connect(...) with a template: named at $BYNAME_LINE" 0 \
    || check "by-name connect(...) with a template: named at $BYNAME_LINE" 1

# A --only filter that matches nothing must be an error, not a vacuous pass: a
# typo in this file would otherwise turn one of the controls above green forever.
OUT="$(python3 "$ENGINE" --root "$WORK/tree" --only 'airflow/dags/does_not_exist.py' 2>&1)"; RC=$?
check "--only with a path that is not scanned is exit 2, not a pass (rc=$RC)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# --- part 4: the owner is exempt, and a missing tree is not a pass -----------
echo
echo "--- part 4: the owner, the delegating shape, and a tree with nothing to scan"
# The owner module legitimately reads the profile and renders the template; the
# rule it must satisfy is that it is never NAMED by the scan — asserted in parts
# 1 and 2. Here: a copy of ONLY the owner is clean, so the exemption is the file,
# not the tree.
mkdir -p "$WORK/owner/airflow/dags/tools"
cp "$ROOT/$OWNER" "$WORK/owner/airflow/dags/tools/edw.py"
OUT="$(python3 "$ENGINE" --root "$WORK/owner" 2>&1)"; RC=$?
check "a tree holding only the owner passes (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
has "$OUT" 'scanned 1 python files' \
    && check "…and it was actually scanned (1 file)" 0 \
    || check "…and it was actually scanned (1 file)" 1

mkdir -p "$WORK/empty"
OUT="$(python3 "$ENGINE" --root "$WORK/empty" 2>&1)"; RC=$?
check "a tree with no airflow/ or superset/ is exit 2, not a pass (rc=$RC)" \
    "$([ "$RC" = 2 ] && echo 0 || echo 1)"

# 4c. the shape the rule is asking for: the same profile read, but the credential
# and the connection come from the owner. It must stay clean — a rule that fires on
# every yaml-load would be turned off by the first person it annoyed.
mkdir -p "$WORK/delegating/airflow/dags/tools"
cp "$ROOT/$OWNER" "$WORK/delegating/airflow/dags/tools/edw.py"
mkdir -p "$WORK/delegating/superset"
cat > "$WORK/delegating/airflow/dags/good_loader.py" <<'EOS'
import psycopg2
import yaml

from tools import edw


def target_name(profiles_dir="/opt/airflow/dbt"):
    with open(profiles_dir + "/profiles.yml") as fh:
        return (yaml.safe_load(fh) or {}).get("grocery", {}).get("target")


def connect_now():
    return psycopg2.connect(**edw.profile_params())
EOS
OUT="$(python3 "$ENGINE" --root "$WORK/delegating" 2>&1)"; RC=$?
check "a consumer that yaml-loads the profile and connects via edw passes (rc=$RC)" \
    "$([ "$RC" = 0 ] && echo 0 || echo 1)"
has "$OUT" 'good_loader.py' \
    && check "…and the delegating file is not named" 1 \
    || check "…and the delegating file is not named" 0

# 4d. the shapes that must stay CLEAN, because a guard that cries wolf gets
# switched off: (i) `from psycopg2 import connect` delegating to the owner, and
# (ii) a bare `PASSWORD` literal in a file that reaches NEITHER credential — no
# libpq connection (this engine's rule) and no Superset login
# (`e2e-testing/test-superset-login-credential.sh`'s rule).
#
# This used to read "a file that never opens a libpq connection", and the fixture
# was a Superset UI login — which was fine only while the seed could assume the
# published `admin` pair. `generate-secrets.sh` rotates the password on every fresh
# install, so that shape is now a DEFECT, just not this engine's: it is policed by
# the sibling suite named below (t_3431ab85). Narrowing the exemption to "reaches
# neither credential" keeps this file's rule honest without claiming the login
# shape has no owner.
cat > "$WORK/delegating/airflow/dags/good_by_name.py" <<'EOS'
from psycopg2 import connect

from tools import edw


def connect_now():
    return connect(**edw.profile_params())
EOS
cat > "$WORK/delegating/superset/cli_constant.py" <<'EOS2'
"""A credential-shaped constant in a module that reaches no credential at all."""
import sys

PASSWORD = "admin"


def main(argv):
    print(f"{'argument received' if argv else 'no argument'}: {len(PASSWORD)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
EOS2
# …and the Superset login shape, which this engine must stay SILENT about while
# the sibling suite reds on it: the two rules are disjoint on purpose.
cat > "$WORK/delegating/superset/ui_login.py" <<'EOS3'
import requests

PASSWORD = "admin"


def login(base_url):
    return requests.post(base_url + "/api/v1/security/login",
                         json={"password": PASSWORD})
EOS3
OUT="$(python3 "$ENGINE" --root "$WORK/delegating" 2>&1)"; RC=$?
check "by-name connect via edw + a credential literal that reaches nothing stay clean (rc=$RC)" \
    "$([ "$RC" = 0 ] && echo 0 || echo 1)"
# The negative control has to exist to mean anything: a heredoc into a directory
# that was never created fails on stderr and would leave this green forever.
[ -f "$WORK/delegating/superset/cli_constant.py" ] \
    && check "…the no-credential fixture was actually written" 0 \
    || check "…the no-credential fixture was actually written" 1
[ -f "$WORK/delegating/superset/ui_login.py" ] \
    && check "…the Superset-login fixture was actually written" 0 \
    || check "…the Superset-login fixture was actually written" 1
has "$OUT" 'good_by_name.py' \
    && check "…the by-name delegating file is not named" 1 \
    || check "…the by-name delegating file is not named" 0
has "$OUT" 'cli_constant.py' \
    && check "…the no-credential file is not named" 1 \
    || check "…the no-credential file is not named" 0
has "$OUT" 'ui_login.py' \
    && check "…the Superset UI login is out of scope here (silent by design)" 1 \
    || check "…the Superset UI login is out of scope here (silent by design)" 0
# The cross-reference is a claim, so hold it to a file: if the sibling suite is
# renamed or removed, this exemption loses its owner and must not stay quiet.
[ -f "$ROOT/e2e-testing/test-superset-login-credential.sh" ] \
    && check "…and the suite that polices that shape exists (test-superset-login-credential.sh)" 0 \
    || check "…and the suite that polices that shape exists (test-superset-login-credential.sh)" 1

# --- part 5: every tracked dbt profile the owner renders ----------------------
# The engine above scans *.py. The credential the python consumers resolve comes
# out of `airflow/dbt/profiles.yml`, so a literal there defeats the one-owner
# contract while every python file stays clean — measured: the support pipeline
# added `password: postgres` to that file (bba24bf) and this suite's part 1 caught
# only the python dict beside it. `support_ingest_api.py` is fixed in the same
# commit as this part.
#
# t_bca11a62: the first version of the checker hardcoded that ONE path, so at
# main 179516a it printed `PASS 2 password line(s)` while
# `dbt-docs/profiles.yml:9` carried `env_var('POSTGRES_PASSWORD', 'postgres')` —
# a working credential on dev/106 (whose role password IS `postgres`). The
# checker now globs **/profiles.yml, and the red control below is that exact line.
echo
echo "--- part 5: the tracked dbt profiles carry no credential"
PROFILE_CHECK="$ROOT/e2e-testing/lib/check_profile_credential.py"
if [ ! -f "$PROFILE_CHECK" ]; then
    check "the profile checker exists ($PROFILE_CHECK)" 1
else
    check "the profile checker exists" 0
    OUT="$(python3 "$PROFILE_CHECK" --root "$ROOT" 2>&1)"; RC=$?
    check "the shipped profiles pass (rc=$RC)" \
        "$([ "$RC" = 0 ] && echo 0 || echo 1)"
    # Both files, named with their line counts: coverage is the property, so a
    # checker that quietly went back to one path fails here even at rc=0.
    has "$OUT" 'PASS 3 password line(s) in 2 file(s)' \
        && check "…and it checked every profiles file (2 files, 3 password lines)" 0 \
        || check "…and it checked every profiles file: $OUT" 1
    has "$OUT" 'airflow/dbt/profiles.yml (2)' \
        && check "…naming airflow/dbt/profiles.yml (grocery + support)" 0 \
        || check "…naming airflow/dbt/profiles.yml (grocery + support): $OUT" 1
    has "$OUT" 'dbt-docs/profiles.yml (1)' \
        && check "…naming dbt-docs/profiles.yml (the file it used to skip)" 0 \
        || check "…naming dbt-docs/profiles.yml (the file it used to skip): $OUT" 1

    # red control: the exact shape bba24bf shipped — a literal in the support output
    BADDIR="$WORK/badprofile"
    mkdir -p "$BADDIR/airflow/dbt"
    cp "$ROOT/airflow/dbt/profiles.yml" "$BADDIR/airflow/dbt/profiles.yml"
    BADLINE="$(grep -n "env_var('POSTGRES_PASSWORD'" \
        "$BADDIR/airflow/dbt/profiles.yml" | tail -1 | cut -d: -f1)"
    if [ -z "$BADLINE" ]; then
        check "the red-control fixture has a target line" 1
    else
        check "the red-control fixture has a target line" 0
        python3 - "$BADDIR/airflow/dbt/profiles.yml" "$BADLINE" <<'PY'
import sys
path, n = sys.argv[1], int(sys.argv[2])
lines = open(path, encoding="utf-8").read().splitlines()
lines[n - 1] = "      password: postgres"
open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")
PY
        OUT="$(python3 "$PROFILE_CHECK" --root "$BADDIR" 2>&1)"; RC=$?
        check "a literal in the support output FAILS (rc=$RC)" \
            "$([ "$RC" = 1 ] && echo 0 || echo 1)"
        has "$OUT" "airflow/dbt/profiles.yml:$BADLINE: profile-password-literal" \
            && check "…named at profiles.yml:$BADLINE (profile-password-literal)" 0 \
            || check "…named at profiles.yml:$BADLINE: $OUT" 1
        has "$OUT" "1 finding(s)" \
            && check "…exactly one finding (the other output stays clean)" 0 \
            || check "…exactly one finding (the other output stays clean): $OUT" 1

        # the fallback spelling: an env_var template with a PUBLISHED default is
        # the same defect one step quieter.
        python3 - "$BADDIR/airflow/dbt/profiles.yml" "$BADLINE" <<'PY'
import sys
path, n = sys.argv[1], int(sys.argv[2])
lines = open(path, encoding="utf-8").read().splitlines()
lines[n - 1] = "      password: \"{{ env_var('POSTGRES_PASSWORD', 'postgres') }}\""
open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")
PY
        OUT="$(python3 "$PROFILE_CHECK" --root "$BADDIR" 2>&1)"; RC=$?
        check "a published default inside env_var FAILS (rc=$RC)" \
            "$([ "$RC" = 1 ] && echo 0 || echo 1)"
    fi

    # red control (t_bca11a62): the profile the first checker could not see. The
    # fixture is the exact line 179516a shipped in dbt-docs/profiles.yml — the
    # published fallback — and nothing else: --root here finds ONE file, so a pass
    # would mean the glob still only looks at airflow/dbt.
    DOCSDIR="$WORK/baddocs"
    mkdir -p "$DOCSDIR/dbt-docs"
    cp "$ROOT/dbt-docs/profiles.yml" "$DOCSDIR/dbt-docs/profiles.yml"
    DOCLINE="$(grep -n "env_var('POSTGRES_PASSWORD'" \
        "$DOCSDIR/dbt-docs/profiles.yml" | tail -1 | cut -d: -f1)"
    if [ -z "$DOCLINE" ]; then
        check "the dbt-docs red-control fixture has a target line" 1
    else
        check "the dbt-docs red-control fixture has a target line" 0
        python3 - "$DOCSDIR/dbt-docs/profiles.yml" "$DOCLINE" <<'PY'
import sys
path, n = sys.argv[1], int(sys.argv[2])
lines = open(path, encoding="utf-8").read().splitlines()
lines[n - 1] = "      password: \"{{ env_var('POSTGRES_PASSWORD', 'postgres') }}\""
open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")
PY
        OUT="$(python3 "$PROFILE_CHECK" --root "$DOCSDIR" 2>&1)"; RC=$?
        check "179516a's dbt-docs fallback FAILS (rc=$RC)" \
            "$([ "$RC" = 1 ] && echo 0 || echo 1)"
        has "$OUT" "dbt-docs/profiles.yml:$DOCLINE: profile-password-literal" \
            && check "…named at dbt-docs/profiles.yml:$DOCLINE (profile-password-literal)" 0 \
            || check "…named at dbt-docs/profiles.yml:$DOCLINE: $OUT" 1
    fi

    # nothing to scan is exit 2, not a pass — an EMPTY dir, because $WORK itself
    # now holds fixture profiles and a glob would find them.
    mkdir -p "$WORK/nothing"
    OUT="$(python3 "$PROFILE_CHECK" --root "$WORK/nothing" 2>&1)"; RC=$?
    check "a tree with no profiles.yml is exit 2, not a pass (rc=$RC)" \
        "$([ "$RC" = 2 ] && echo 0 || echo 1)"

    # …and so is a profiles file with no `password:` line at all. `seen == 0` is
    # how a glob-based checker would otherwise pass over a tree it did not read.
    NOPWD="$WORK/nopassword/dbt-docs"
    mkdir -p "$NOPWD"
    printf 'grocery:\n  target: dev\n  outputs:\n    dev:\n      type: postgres\n      host: postgres\n' \
        > "$NOPWD/profiles.yml"
    OUT="$(python3 "$PROFILE_CHECK" --root "$WORK/nopassword" 2>&1)"; RC=$?
    check "a profiles.yml with no password: line is exit 2, not a pass (rc=$RC)" \
        "$([ "$RC" = 2 ] && echo 0 || echo 1)"
fi

echo
if [ "$FAILS" = 0 ]; then echo "EDW PYTHON CREDENTIAL TESTS: PASS ($CHECKS assertions)"; exit 0
else echo "EDW PYTHON CREDENTIAL TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
