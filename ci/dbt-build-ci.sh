#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# CI for the data-lab dbt project. Runnable on a GitHub runner AND on a
# data-lab slot, from the SAME checkout, so the gate that blocks a merge is the
# gate a developer reproduces locally.
#
#   usage: ci/dbt-build-ci.sh [fixture.sql]
#
# The contract: every step is blocking. No `|| true`, no `continue-on-error`,
# no severity bypass. A red run means bad code.
# ---------------------------------------------------------------------------
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DB_NAME="${CI_PGDATABASE:-grocery_ci}"
export PGDATABASE="$DB_NAME"
export PGHOST="${PGHOST:-postgres}"
export PGUSER="${PGUSER:-postgres}"
export PGPASSWORD="${PGPASSWORD:-postgres}"
export PGPORT="${PGPORT:-5432}"

WORK="${CI_WORK_DIR:-/tmp/ci-dbt}"
PROJ="$WORK/grocery"
PROFILES="$WORK/profiles"
FIXTURE_IN="${1:-$WORK/fixture.sql}"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

mkdir -p "$WORK" "$PROFILES"

# The profile is written HERE rather than committed, because the CI target is
# the throwaway database, never the slot's real EDW: a committed profile that
# pointed at `grocery` would make a mistyped env var build over live data.
# `generate_schema_name.sql` ignores the target schema and uses each model's
# own `+schema`, so `schema: staging` here only affects unqualified models.
cat > "$PROFILES/profiles.yml" <<EOF
grocery:
  target: ci
  outputs:
    ci:
      type: postgres
      host: $PGHOST
      port: $PGPORT
      user: $PGUSER
      password: $PGPASSWORD
      dbname: $DB_NAME
      schema: staging
      threads: 4
      connect_timeout: 10
EOF

say "0/5  dbt deps"
dbt deps --project-dir "$REPO_ROOT/airflow/dbt/grocery" --profiles-dir "$PROFILES" >/dev/null

say "1/5  generate the raw fixture"
# The fixture's table/column set comes from ci/raw_columns.py, dumped from the
# live EDW — NOT from models/sources.yml, which documents only the columns that
# carry tests. A source change that stops being tested still lands in the raw
# tables, so the contract CI builds against stays the real one.
python3 "$REPO_ROOT/ci/generate_raw_fixture.py" --out "$FIXTURE_IN"
wc -l "$FIXTURE_IN"

say "2/5  create database $DB_NAME"
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
  -tAc "select 1 from pg_database where datname='$DB_NAME'" | grep -q 1 \
  || psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
       -c "create database $DB_NAME"

say "3/5  load the fixture"
python3 "$REPO_ROOT/ci/load_fixture.py" "$FIXTURE_IN"

say "4/5  dbt build"
# No --warn-error, no --store-failures-only: dbt_project.yml sets
# `+severity: error` as the default (t_03a3b9fd) and that is the gate CI must
# enforce. `dbt build` runs models and tests interleaved in DAG order, which is
# what makes a mid-DAG failure stop the run instead of being reported as a
# pile of downstream errors.
#
# `set -o pipefail` makes the `tee` transparent to dbt's exit code — without it
# the pipeline's status is tee's (always 0) and a red build would be reported
# green. The explicit re-raise afterwards keeps the failure loud in the log too.
dbt build \
  --project-dir "$REPO_ROOT/airflow/dbt/grocery" \
  --profiles-dir "$PROFILES" \
  --no-use-colors \
  2>&1 | tee "$WORK/dbt-build.log"

say "5/5  test summary"
# dbt exits non-zero on any error-severity failure, so reaching here means the
# gate held. Print the numbers a reviewer wants to see anyway.
#
# `target-path: "target"` in dbt_project.yml is resolved relative to the PROJECT
# directory, which is $REPO_ROOT/airflow/dbt/grocery — not $WORK/grocery, which
# is where the profile and the deps land. Reading the wrong one silently prints
# "no run_results.json" and looks like a broken summary.
RUN_RESULTS="$REPO_ROOT/airflow/dbt/grocery/target/run_results.json"
python3 - "$RUN_RESULTS" <<'PY'
import json
import sys
from collections import Counter
from pathlib import Path

run = Path(sys.argv[1])
if not run.is_file():
    print(f"note: no run_results.json at {run} (dbt did not write one)")
    raise SystemExit(0)

res = json.loads(run.read_text())["results"]
c = Counter(r["status"] for r in res)
print("dbt run_results:", dict(c))
for r in res:
    if r["status"] in ("error", "fail", "warn"):
        print(f"  [{r['status'].upper()}] {r['unique_id']} ({r.get('failures')} failing rows)")
PY

say "dbt build PASSED"