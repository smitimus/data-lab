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
export PGPASSWORD="${PGPASSWORD:-${POSTGRES_PASSWORD:-postgres}}"
export PGPORT="${PGPORT:-5432}"

WORK="${CI_WORK_DIR:-/tmp/ci-dbt}"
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

say "0/6  dbt deps"
dbt deps --project-dir "$REPO_ROOT/airflow/dbt/grocery" --profiles-dir "$PROFILES" >/dev/null

say "1/6  generate the raw fixture"
# The fixture's table/column set comes from ci/raw_columns.py, dumped from the
# live EDW — NOT from models/sources.yml, which documents only the columns that
# carry tests. A source change that stops being tested still lands in the raw
# tables, so the contract CI builds against stays the real one.
python3 "$REPO_ROOT/ci/generate_raw_fixture.py" --out "$FIXTURE_IN"
wc -l "$FIXTURE_IN"

say "2/6  create database $DB_NAME"
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
  -tAc "select 1 from pg_database where datname='$DB_NAME'" | grep -q 1 \
  || psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
       -c "create database $DB_NAME"

say "3/6  load the fixture"
python3 "$REPO_ROOT/ci/load_fixture.py" "$FIXTURE_IN"

say "4/6  dbt build"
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

say "5/6  test summary"
# dbt exits non-zero on any error-severity failure, so reaching here means the
# gate held. Print the numbers a reviewer wants to see anyway.
#
# `target-path: "target"` in dbt_project.yml is resolved relative to the PROJECT
# directory, which is $REPO_ROOT/airflow/dbt/grocery — not $WORK, which holds
# the generated profile and the build log. Reading the wrong one silently prints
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

say "6/6  degraded-raw build: raw_inv.products WITHOUT supplier_assigned_at"
# WHY THIS STEP EXISTS (t_8f8f69c1). `stg_inv_products` probes raw_inv.products
# for BOTH `supplier_id` and `supplier_assigned_at`, because the API projection
# (`/grocery/inventory/products`) is the only way a column reaches the landzone:
# a slot whose verisim image predates the key (or whose raw table was ingested
# before the re-ingest) has no such COLUMN, and a plain column reference in the
# model fails at PARSE time and takes `dbt run --select staging` down with it.
# The guard is two-branch, so on the main fixture (which HAS the column) only
# the REAL arm ever compiles and the degraded arm could rot for months with CI
# green — the exact defect class of t_e242247b.
#
# So: build stg_inv_products against a second database whose raw_inv.products is
# the pre-1.3.23 SHAPE (no supplier_assigned_at column), and assert the built
# relation publishes `supplier_assigned_at` as a typed timestamp NULL with
# `supplier_assigned_at_available = false` while `supplier_id` still resolves.
# Also assert the main build took the REAL arm (available = true, non-null
# epoch), so neither branch can silently stop compiling.

# 6a. the main fixture build took the real arm.
MAIN_ARM="$(psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DB_NAME" -tAc \
  "select count(*) filter (where supplier_assigned_at_available)
      || '/' || count(*) filter (where supplier_assigned_at is not null)
      || '/' || count(*)
   from staging.stg_inv_products")"
MAIN_REAL="$(psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DB_NAME" -tAc \
  "select (count(*) > 0
           and count(*) filter (where not supplier_assigned_at_available) = 0
           and count(*) filter (where supplier_assigned_at is null) = 0)
   from staging.stg_inv_products")"
echo "main fixture stg_inv_products (available/non-null/rows): $MAIN_ARM"
[ "$MAIN_REAL" = "t" ] || {
  echo "::error title=stg_inv_products took the DEGRADED arm on a raw table that HAS supplier_assigned_at::" >&2
  echo "  the probe is reading the raw relation wrongly (available/non-null/rows: $MAIN_ARM)" >&2
  exit 1
}

# 6b. a database holding ONLY the pre-1.3.23 raw_inv.products shape.
DEG_DB="${DB_NAME}_oldimg"
DEG_PROFILES="$WORK/profiles_oldimg"
mkdir -p "$DEG_PROFILES"
sed "s/dbname: $DB_NAME/dbname: $DEG_DB/" "$PROFILES/profiles.yml" > "$DEG_PROFILES/profiles.yml"
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
  -c "drop database if exists $DEG_DB" >/dev/null
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres \
  -c "create database $DEG_DB"
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DEG_DB" \
  -c "create schema raw_inv; create schema raw_pos;" \
  -c "create table raw_inv.products (
        inv_product_id text, product_id text, product_name text, category text,
        sku text, reorder_point text, reorder_qty text, unit_of_measure text,
        supplier_id text, supplier_name text, lead_time_days text,
        _sdc_extracted_at text, _sdc_batched_at text, _sdc_deleted_at text);" \
  -c "create table raw_pos.products (
        product_id text, name text, category text, sku text);" \
  -c "insert into raw_inv.products (inv_product_id, product_id, product_name, category,
        sku, reorder_point, reorder_qty, unit_of_measure, supplier_id, supplier_name,
        lead_time_days)
      values ('IP-DEGRADE', 'P-DEGRADE', 'Product 1', 'Cat1', 'SKU-1', '20', '50',
              'each', 'SUP01', 'Acme', '5');" \
  -c "insert into raw_pos.products (product_id, name, category, sku)
      values ('P-DEGRADE', 'Product 1', 'Cat1', 'SKU-1');"

# 6c. build the model against that shape. A parse-time or run-time error here
#     is the guard failing on a slot that genuinely looks like this.
dbt run --select stg_inv_products \
  --project-dir "$REPO_ROOT/airflow/dbt/grocery" \
  --profiles-dir "$DEG_PROFILES" \
  --no-use-colors

# 6d. the degraded arm's published shape.
DEG_TYPE="$(psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DEG_DB" -tAc \
  "select data_type from information_schema.columns
   where table_schema = 'staging' and table_name = 'stg_inv_products'
     and column_name = 'supplier_assigned_at'")"
[ "$DEG_TYPE" = "timestamp with time zone" ] || {
  echo "::error title=degraded arm publishes the wrong type::" >&2
  echo "  stg_inv_products.supplier_assigned_at on a pre-1.3.23 raw table is '$DEG_TYPE', want 'timestamp with time zone'" >&2
  exit 1
}
DEG_ROW="$(psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DEG_DB" -tAc \
  "select count(*)
      || '/' || count(*) filter (where not supplier_assigned_at_available)
      || '/' || count(*) filter (where supplier_assigned_at is null)
      || '/' || count(*) filter (where supplier_id_available and supplier_id = 'SUP01')
   from staging.stg_inv_products")"
# rows / unavailable-flag-true / epoch-null / supplier_id-still-real
[ "$DEG_ROW" = "1/1/1/1" ] || {
  echo "::error title=degraded stg_inv_products build did not publish the documented shape::" >&2
  echo "  got rows/unavailable/null-epoch/real-supplier-id = $DEG_ROW, want 1/1/1/1" >&2
  exit 1
}
echo "degraded build ok: rows/unavailable/null-epoch/real-supplier-id = $DEG_ROW; column type $DEG_TYPE"

say "dbt build PASSED"
