#!/usr/bin/env bash
# Build the candidate dbt project against a throwaway database seeded with the
# raw schema of the test slot's live EDW (the real pre-change shape), so the
# new staging models, the safety-stock mart and the four reconciliation tests are
# exercised against a database rather than only parsed.
set -euo pipefail

# The airflow-worker container runs as a non-root user, so everything it writes
# has to live under a path it owns — /opt/dbtci is not writable there (measured:
# "mkdir: cannot create directory '/opt/dbtci': Permission denied"). The PROJECT
# is copied too, not used in place: `dbt deps` writes dbt_packages/ and dbt writes
# target/ and logs/, all inside the project dir.
WORK=/tmp/dbtci
PROJ=/tmp/dbtci/grocery
DB=grocery_cand

docker exec airflow-worker mkdir -p "$WORK/profiles" "$PROJ"
docker exec airflow-worker cp -a /opt/dbtbuild/airflow/dbt/grocery/. "$PROJ/"
# The profile is written HOST-side and copied in: `docker exec sh -c 'cat > ...'`
# without stdin redirection silently creates an EMPTY file (measured — dbt then
# reports "the profiles.yml file at ... is empty"), which reads like a dbt
# problem and is not one.
cat > /tmp/profiles-cand.yml <<'EOF'
grocery:
  target: ci
  outputs:
    ci:
      type: postgres
      host: postgres
      port: 5432
      user: postgres
      password: postgres
      dbname: grocery_cand
      schema: staging
      threads: 4
      connect_timeout: 10
EOF
docker cp /tmp/profiles-cand.yml airflow-worker:"$WORK/profiles/profiles.yml" >/dev/null
echo "--- profile written ---"
docker exec airflow-worker cat "$WORK/profiles/profiles.yml"

# A fresh database, then the live raw schemas copied in. pg_dump creates each
# schema itself, so this does NOT pre-create them — under `set -e` the
# "schema already exists" from a pre-create would abort the run before the first
# table was copied.
#
# The database is DROPPED AND RECREATED every run, not reused when present: a
# previous run leaves the schemas behind, and re-dumping into them emits
# "multiple primary keys for table X are not allowed" for every table, which
# leaves the fixture half-built and dbt then fails on a PARSE error that looks
# like a project defect.
docker exec postgres psql -U postgres -d postgres -q -c "drop database if exists $DB"
docker exec postgres psql -U postgres -d postgres -c "create database $DB"

for s in raw_hr raw_pos raw_online raw_timeclock raw_ordering raw_fulfillment raw_transport raw_inv raw_pricing; do
  echo "-- cloning $s"
  docker exec postgres pg_dump -U postgres --schema-only --schema="$s" grocery \
    | docker exec -i postgres psql -U postgres -d "$DB" -q 2>&1 | grep -v "already exists" || true
done

echo "=== raw_inv tables in the throwaway db (the two new ones must be ABSENT) ==="
docker exec postgres psql -U postgres -d "$DB" -tAc \
  "select table_name from information_schema.tables where table_schema='raw_inv' order by 1"

echo "=== dbt deps ==="
docker exec airflow-worker dbt deps --project-dir "$PROJ" --profiles-dir "$WORK/profiles" >/dev/null

echo "=== dbt build ==="
docker exec airflow-worker dbt build \
  --project-dir "$PROJ" --profiles-dir "$WORK/profiles" --no-use-colors \
  2>&1 | tee /tmp/dbt-build-cand.log | tail -40

echo "=== summary ==="
docker exec airflow-worker python - <<'PY'
import json
from collections import Counter
from pathlib import Path
p = Path("/tmp/dbtci/grocery/target/run_results.json")
if not p.is_file():
    print("no run_results.json")
    raise SystemExit(0)
res = json.loads(p.read_text())["results"]
print("counts:", dict(Counter(r["status"] for r in res)))
for r in res:
    if r["status"] in ("error", "fail", "warn"):
        print(f"  [{r['status'].upper()}] {r['unique_id']} fail={r.get('failures')}")
PY