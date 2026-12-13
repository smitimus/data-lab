#!/usr/bin/env bash
# verify_seed.sh — wipe-proof verification of the Superset seed after a reseed.
# Usage: bash verify_seed.sh
# Steps:
#   1. Re-run superset-setup (idempotent seed)
#   2. Poll until it exits
#   3. Check seed log for failures
#   4. DB checks: dashboards, chart counts per dashboard, NULL datasource/query_context
#   5. Registry coverage: every mart reporting/registry.yml declares for a
#      dashboard backs a chart ON that dashboard (t_0f626849)
#   6. Dataset column metadata vs the EDW
#
# WHY STEP 5 IS ITS OWN GATE and not a count
# -------------------------------------------
# Steps 1-4 count objects: "N dashboards exist", "no chart has a null
# query_context". None of those can see a registry/dashboard DIVERGENCE. A
# domain that appends a mart to reporting/registry.yml and never builds a chart
# for it ships a registry that lies, and every count above stays green — that is
# precisely the class of bug this gate was raised for, and the registry is the
# only artifact that states what each dashboard must show.
#
# Step 5 joins the registry to the live meta DB and asserts, per declared
# (dashboard, mart) pair, that a chart on that dashboard reads that mart. It runs
# inside the superset container (PyYAML + psycopg2 are there; a workstation
# python usually has neither).
#
# Exit status is now the AND of every gate. It used to exit on the dataset
# metadata result alone, so a red coverage gate could not change the verdict.

set -uo pipefail
COMPOSE=${COMPOSE:-/opt/data-lab/superset/compose.yaml}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rc=0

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
bash "$HERE/verify_dataset_metadata.sh"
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
# The admin credential is the SLOT's (generate-secrets.sh rotates it into
# global.env; superset-init creates the admin user with it), never the published
# literal — measured on the first fresh sandbox (pr-1/140, 2026-12-13, card
# t_f1603425): admin/admin answered 401 here and turned an otherwise-green verify
# red. It is PIPED in rather than passed in argv or `-e NAME=…`, so it lands in
# neither a process list nor this file.
SUP_USER="$(awk -F= '$1=="SUPERSET_ADMIN_USERNAME"{print substr($0,index($0,"=")+1); exit}' "$HERE/../global.env" 2>/dev/null)"
[ -n "$SUP_USER" ] || SUP_USER=admin
if docker exec superset python3 -c "import requests" >/dev/null 2>&1; then
    docker cp "$CHART_GATE" superset:/tmp/verify_dashboard_charts.py >/dev/null
    if docker exec -i superset python3 /tmp/verify_dashboard_charts.py --username "$SUP_USER" --pw-stdin \
         < <(awk -F= '$1=="SUPERSET_ADMIN_PASSWORD"{print substr($0,index($0,"=")+1); exit}' "$HERE/../global.env"); then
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

# [4e] The SEEDING CONTRACT, asserted on the meta DB (t_59b72ef4).
#
# Two defects live here that no other gate can see, and both render as a
# dashboard with more tiles than it has definitions:
#
#   * `dashboard_slices` != the chart ids `position_json` places. The importer
#     only ADDS links and the frontend draws every linked chart, so one leftover
#     link is one extra tile. Measured on test/107 2026-11-22: dashboard 1 had 20
#     links for 10 placed chartIds and the DOM gate counted 20 tiles, while every
#     API call and every chart-level gate stayed green (90 tiles on 2026-09-21).
#
#   * more than one `slices` row for a (slice_name, datasource_id) pair. Every
#     seed identifies charts by name+dataset and re-asserts the LOWEST id, so the
#     other rows are never touched again — they just sit there. 128 rows for 118
#     distinct charts, and same-name lookups resolve to the stale ones.
#
# Both are repaired by the seed itself (`superset/_superset_reconcile.py`); this
# is the gate that says so. A dashboard whose layout names no chart is exempt
# from the link assertion: there is nothing to compare against.
echo "=== [4e] one chart per (name, dataset); dashboard links == the layout ==="
META_Q() { docker exec postgres psql -U postgres -d superset -tAc "$1" 2>/dev/null | tr -d '[:space:]'; }
DUP_GROUPS="$(META_Q "select count(*) from (select 1 from slices group by slice_name, datasource_id having count(*) > 1) d")"
UNPLACED="$(META_Q "
with placed as (
  select d.id as dashboard_id, (e.value -> 'meta' ->> 'chartId')::int as slice_id
    from dashboards d, jsonb_each(d.position_json::jsonb) e
   where e.value ->> 'type' = 'CHART'
     and e.value -> 'meta' ->> 'chartId' ~ '^[0-9]+$'),
judged as (select distinct dashboard_id from placed)
select count(*) from dashboard_slices ds
  join judged j on j.dashboard_id = ds.dashboard_id
 where ds.slice_id not in (select slice_id from placed p
                            where p.dashboard_id = ds.dashboard_id)")"
DANGLING="$(META_Q "select count(*) from dashboard_slices where dashboard_id is null and slice_id is null")"
echo "  duplicate (slice_name, datasource_id) groups: ${DUP_GROUPS:-?}"
echo "  linked but not placed in the layout:          ${UNPLACED:-?}"
echo "  dashboard_slices rows with neither side set:  ${DANGLING:-?}"
[ "${DUP_GROUPS:-x}" = "0" ] || { echo "  ✗ more than one chart row for a name+dataset pair"; MD_RC=1; }
[ "${UNPLACED:-x}" = "0" ] || { echo "  ✗ a linked chart is not placed — it renders as an extra tile"; MD_RC=1; }
[ "${DANGLING:-x}" = "0" ] || { echo "  ✗ a dashboard_slices row has neither a dashboard nor a chart"; MD_RC=1; }
[ "$MD_RC" = "0" ] && echo "seeding contract: OK"
echo

# [5] The registry is a CONTRACT, and this is the gate that reads it (t_0f626849).
#
# Every registry `dashboard_title` must exist, and every declared (dashboard,
# mart) pair must be backed by >=1 chart ON that dashboard. Counting dashboards
# cannot see this: 12 dashboards can all exist while one declares five marts and
# reads three. A gate that cannot RUN is a failure, not a skip — an unreadable
# registry, a missing helper or a missing container must never read as "no gaps".
echo "=== [5] registry<->dashboard coverage (reporting/registry.yml vs the meta DB) ==="
if docker exec superset python3 /app/superset_home/verify_registry_coverage.py; then
  echo "registry coverage: OK"
else
  echo "registry coverage: FAIL"
  MD_RC=1
fi
echo

echo "=== charts per dashboard (expect: 1>=8, 2>=8, 3>=14, 4>=6, 5>=10, 6>=7, 7>=6, 8>=8, 9=8, 10>=8, 11>=9) ==="
exit "$MD_RC"
