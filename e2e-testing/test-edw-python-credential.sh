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
#           literal, template reaching libpq, and — the one that used to slip
#           through — dbt's profile yaml-loaded in-file and handed to psycopg2),
#           so a rule that stops firing is caught even while the others still do;
#   part 4  the owner module is exempt (it is where the template and the profile
#           read live), the delegating shape is clean, and a tree with no airflow/
#           is exit 2, not a silent pass.
#
# No database, no docker, no network: everything runs on throwaway copies.
#
# usage: bash test-edw-python-credential.sh [--root <tree>]
# exit 0 = all assertions hold, 1 = at least one does not, 2 = bad usage
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
case "${1:-}" in
    --root) ROOT="$(cd "${2:?--root needs a path}" && pwd)" ;;
    "")     ;;
    *)      echo "test-edw-python-credential: unknown argument: $1" >&2; exit 2 ;;
esac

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

# --- part 1: the shipped tree passes, and the scan is whole-tree -------------
echo
echo "--- part 1: the shipped tree"
OUT="$(python3 "$ENGINE" --root "$ROOT" 2>&1)"; RC=$?
check "the tree passes (rc=$RC)" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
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
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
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
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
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
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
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
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
has "$OUT" "airflow/dags/leak_pgpassword.py:$PGLINE: pgpassword-literal" \
    && check "PGPASSWORD= value: named at $PGLINE (pgpassword-literal)" 0 \
    || check "PGPASSWORD= value: named (pgpassword-literal)" 1

# 3e. the kwarg form of the same defect: dict(password="…").
cat > "$WORK/tree/airflow/dags/leak_kwarg.py" <<'EOS'
EDW = dict(host="postgres", port=5432, user="postgres",
           password="postgres", dbname="grocery")
EOS
KWLINE="$(grep -n 'password=' "$WORK/tree/airflow/dags/leak_kwarg.py" | cut -d: -f1)"
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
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
OUT="$(python3 "$ENGINE" --root "$WORK/tree" 2>&1)"; RC=$?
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

echo
if [ "$FAILS" = 0 ]; then echo "EDW PYTHON CREDENTIAL TESTS: PASS ($CHECKS assertions)"; exit 0
else echo "EDW PYTHON CREDENTIAL TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
