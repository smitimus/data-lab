#!/usr/bin/env bash
# verify_seed.sh — wipe-proof verification of the Superset seed after a reseed.
# Usage: bash verify_seed.sh
# Steps:
#   1. Re-run superset-setup (idempotent seed)
#   2. Poll until it exits
#   3. Check seed log for failures
#   4. DB checks: dashboards=11, chart counts per dashboard, NULL datasource/query_context, bar-on-snapshot
#   5. Optional: render-check via authenticated API (chart/data) with throttle

set -uo pipefail
COMPOSE=/opt/data-lab/superset/compose.yaml

echo "=== [1] Re-seeding (idempotent) ==="
docker rm superset-setup 2>/dev/null >/dev/null
docker compose -f "$COMPOSE" up -d --force-recreate superset-setup >/dev/null 2>&1

echo "=== [2] Waiting for superset-setup to finish ==="
for i in $(seq 1 60); do
    ST=$(docker inspect superset-setup --format '{{.State.Status}}' 2>/dev/null)
    EX=$(docker inspect superset-setup --format '{{.State.ExitCode}}' 2>/dev/null)
    if [ "$ST" = "exited" ]; then echo "setup exited code=$EX after ${i}0s"; break; fi
    sleep 10
done

echo
echo "=== [3] Seed log failures ==="
FAILS=$(docker logs superset-setup 2>&1 | grep -cE "✗" || true)
echo "✗ lines: $FAILS"
docker logs superset-setup 2>&1 | grep -E "✗" | sort | uniq -c | sort -rn | head -10

echo
echo "=== [4] DB checks (superset meta) ==="
docker exec postgres psql -U postgres -d superset -t <<'SQL'
select 'dashboards: ' || count(*) from dashboards;
select 'charts: ' || count(*) from slices;
select 'per-dashboard: ' || dashboard_id || ' = ' || count(*)
  from dashboard_slices group by 1 order by 1;
select 'NULL datasource_id: ' || count(*) from slices where datasource_id is null;
select 'NULL query_context: ' || count(*) from slices where query_context is null;
SQL

echo
echo "=== [4b] dataset column metadata gate (mart datasets vs the EDW) ==="
bash "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/verify_dataset_metadata.sh"
MD_RC=$?
echo

# [4c] Every seeded chart must RETURN ROWS, not merely exist.
#
# The checks above cannot see a chart wired to the wrong column: such a chart has
# a datasource, a query_context and a row in `slices`, so every DB count passes,
# and it renders as an empty tile. `verify_dashboard_charts.py` replays each
# placed chart's own query_context through /api/v1/chart/data and fails on a
# zero-row or errored query. It is best-effort here — it needs the superset
# container's Python (requests) and a live instance, so a failure to RUN is
# reported and does not turn an otherwise-passing verify red; a failure to FIND
# DATA does.
echo "=== [4c] chart-data gate (every placed chart returns rows) ==="
CHART_GATE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/verify_dashboard_charts.py"
if docker exec superset python3 -c "import requests" >/dev/null 2>&1; then
    docker cp "$CHART_GATE" superset:/tmp/verify_dashboard_charts.py >/dev/null
    if docker exec superset python3 /tmp/verify_dashboard_charts.py; then
        echo "chart-data gate: OK"
    else
        echo "chart-data gate: FAILED — a chart renders empty or errors (see above)"
        MD_RC=1
    fi
else
    echo "chart-data gate: SKIPPED (requests unavailable in the superset container)"
fi
echo

# [4d] The dbt documentation floor (t_88d6a5cd). An undocumented model is not a
# broken model: `dbt parse`, the DAG and the mart gate all stay green on a
# project where every mart has no description and no grain, which is the state
# this stack shipped in (8 of 86 described, 0 grains, 0 exposures). The dbt-docs
# catalog rendered a bare column dump with lineage that stopped at the mart
# layer, and nothing said so. This gate reads target/manifest.json and requires
# a description, a grain and a described column per model, plus exposures that
# agree with reporting/registry.yml.
echo "=== [4d] dbt documentation floor (descriptions, grains, exposures) ==="
bash "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/verify_docs.sh"
DOCS_RC=$?
[ "$DOCS_RC" -eq 0 ] || MD_RC=$DOCS_RC
echo

echo "=== charts per dashboard (expect: 1>=8, 2>=8, 3>=14, 4>=6, 5>=10, 6>=7, 7>=6, 8>=8, 9=8, 10>=8, 11>=9) ==="
exit "$MD_RC"
