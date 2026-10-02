#!/usr/bin/env bash
# Baseline: the SAME dbt build, from unmodified main (b5e8920), against the same
# kind of schema-only fixture. Whatever fails here is pre-existing on main and
# is not attributable to the t_959cd040 change.
set -euo pipefail

WORK=/tmp/dbtci-base
DB=grocery_base
SRC=/tmp/t165/base   # git archive of b5e8920, copied into the worker earlier

docker exec airflow-worker mkdir -p "$WORK/profiles" "$WORK/grocery"
docker exec airflow-worker cp -a "$SRC/airflow/dbt/grocery/." "$WORK/grocery/"

cat > /tmp/profiles-base.yml <<'EOF'
grocery:
  target: ci
  outputs:
    ci:
      type: postgres
      host: postgres
      port: 5432
      user: postgres
      password: postgres
      dbname: grocery_base
      schema: staging
      threads: 4
      connect_timeout: 10
EOF
docker cp /tmp/profiles-base.yml airflow-worker:"$WORK/profiles/profiles.yml" >/dev/null

docker exec postgres psql -U postgres -d postgres -q -c "drop database if exists $DB"
docker exec postgres psql -U postgres -d postgres -c "create database $DB"
for s in raw_hr raw_pos raw_online raw_timeclock raw_ordering raw_fulfillment raw_transport raw_inv raw_pricing; do
  docker exec postgres pg_dump -U postgres --schema-only --schema="$s" grocery \
    | docker exec -i postgres psql -U postgres -d "$DB" -q 2>&1 | grep -v "already exists" || true
done

docker exec airflow-worker dbt deps --project-dir "$WORK/grocery" --profiles-dir "$WORK/profiles" >/dev/null
echo "=== dbt build (BASELINE = main b5e8920) ==="
docker exec airflow-worker dbt build --project-dir "$WORK/grocery" \
  --profiles-dir "$WORK/profiles" --no-use-colors > /tmp/dbt-base.log 2>&1 || true
grep -E "Done\." /tmp/dbt-base.log | tail -2

echo "=== baseline failures ==="
docker exec airflow-worker python - <<'PY'
import json
from pathlib import Path
res = json.loads(Path("/tmp/dbtci-base/grocery/target/run_results.json").read_text())["results"]
bad = [r for r in res if r["status"] in ("error", "fail", "warn")]
for r in sorted(bad, key=lambda x: x["unique_id"]):
    kind = "row_count_band" if "row_count_to_be_between" in r["unique_id"] else "OTHER"
    print(f"  [{r['status']}] {kind}: {r['unique_id'].split('.',1)[1][:70]}")
print(f"total baseline failures: {len(bad)}")
PY