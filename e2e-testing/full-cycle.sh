#!/usr/bin/env bash
# full-cycle.sh — End-to-end fresh-instance test for the data-lab stack.
#
# PURPOSE: Prove the entire platform reproduces correctly from a wiped state:
#   stop → wipe conf → reseed (init.sh) → start → verisim backfill →
#   full pipeline (ingest + dbt) → superset seed → automated verification.
#
# Phase 6 drains the scheduler-created catch-up run of grocery_complete_pipeline
# before it triggers the cycle's own, so two pipeline/dbt runs never share the
# EDW — see "phase-6 slot drain" below (t_67bb60ef).
#
# STRICT RULE (Chris, 2026-08-31): any manual/live-DB fix made while this is
# running means the test has FAILED. Fix the repo/process instead, commit,
# and RESTART this script from the top. A pass is only valid on an untouched
# run of the checked-out code.
#
# Usage:
#   bash full-cycle.sh              # full wipe + cycle
#   bash full-cycle.sh --no-wipe    # reuse the LIVE _conf/ and its credentials:
#                                   # phase 2 is skipped and phase 3 runs
#                                   # generate-secrets.sh --no-rotate (fills absent
#                                   # keys only — a published default is KEPT), then
#                                   # start → backfill → pipeline → seed → verify
#   bash full-cycle.sh --verify     # verification phases only (refuses with
#                                   #  exit 3 while a pipeline run is in flight,
#                                   #  and while the raw layer is mid-rebuild)
#
# What each mode may touch (the distinction is the whole point of --no-wipe):
#   (no flag)  destroys and rebuilds: stop → wipe _conf → FULL reseed (fresh
#              secrets, including rotation off any published default) → start →
#              backfill → pipeline → superset seed → verify.
#   --no-wipe  keeps _conf/ AND every credential in it. Its Postgres role and
#              MinIO root user were bootstrapped from global.env and do not
#              follow it, so generate-secrets.sh's rotation branch must not run:
#              it rewrites POSTGRES_PASSWORD / S3_* in the file while the role
#              keeps the old value, and phase 4 then fails its own EDW assertion
#              (t_4a1a8fe2, measured on dev/106). Phase 3 therefore asks for
#              --no-rotate: absent keys are filled, published defaults are kept.
#              The object-storage root pair is one credential: a wholly absent pair is
#              filled, a present pair is kept whole, and a HALF-present pair is
#              refused (exit 4) rather than invented. The deciding fact is
#              whether anything LIVE exists: a
#              --no-wipe run over a missing or EMPTY _conf/ has no credential to
#              preserve, so it takes the ordinary path and generates fresh
#              secrets — "start over without deleting the databases" still works.
#   --verify   writes nothing to the stack's own data, config or metadata:
#              verification gates only. (Phase 8d's control suites create and
#              drop their OWN scratch schemas and a throwaway container, and
#              assert the deployed layers' fingerprints are unchanged; the
#              platform itself is measured, never written.)
#
# Exit 0 = every phase passed with no manual intervention. Exit 1 = failed
# (see LOG_FILE for the failing phase). Exit 2 = bad usage, or the slot's role is
# not an e2e target (`e2e: false` in infra/slots.yaml — a REFUSAL, before any
# phase runs). Exit 3 = REFUSED:
# no data verdict was produced — the platform was not in a state where its data
# can be judged: a tracked pipeline DAG run was in flight, a Superset re-seed
# was still writing, the raw layer had been dropped and not yet rebuilt (the
# last load did not succeed), or the Airflow metadata db was unreadable. See
# `verify_at_rest` below.

set -uo pipefail

DATALAB="${DATALAB:-/opt/data-lab}"
# Default to THIS host's address, never a hardcoded one: a baked-in IP makes the gate
# probe a different machine and report on the wrong instance (found 2026-09-20 — this
# defaulted to <retired-host>, the address of the host being replaced — that host is
# retired now and <test-slot> is the current test slot). When the slot's identity is
# known (below), its `ip` from infra/slots.yaml wins over the route lookup — the gate
# then probes the address the description names, not whatever interface answered.
IP_EXPLICIT="${IP:-}"
IP="${IP:-$(ip route get 1.1.1.1 2>/dev/null | awk '{print $7; exit}')}"
LOG_DIR="${LOG_DIR:-/tmp/e2e-full-cycle}"
LOG_FILE="$LOG_DIR/full-cycle-$(date +%Y%m%d-%H%M%S).log"
RUN_TAG="manual_fullcycle_$(date +%s)"
WIPE=true
VERIFY_ONLY=false
# Exit code for "the platform is not at rest — no data verdict is possible".
# Distinct from 0 (pass), 1 (fail) and 2 (usage) so a refusal can never be
# mistaken for a result.
EXIT_CANNOT_VERIFY=3
# DAGs whose in-flight runs invalidate a data verdict. A bare grocery_dbt run
# leaves the marts half-built just as surely as the umbrella pipeline does, and
# grocery_ingest_api is still writing raw_* while it runs.
# `grocery_retention` is here for the same reason in the other direction: it
# DELETES from raw_* and from the source DB, so a phase that counted rows while
# it was mid-run would be describing a half-trimmed layer — and, because phase 6
# unpauses it, draining it is also how the cycle proves its catch-up run green
# instead of leaving a red one behind at birth (t_010b12d5).
TRACKED_DAGS="${TRACKED_DAGS:-grocery_complete_pipeline grocery_dbt grocery_ingest_api grocery_retention}"
# DAGs that (re)load the raw layer. Used only to answer "did the last load end
# in success?" when a layer is empty: a bare grocery_dbt run cannot empty the
# raw layer, and empty marts behind a *successful* load are a real data verdict
# (the transform did not run), not a rebuild window.
LOAD_DAGS="${LOAD_DAGS:-grocery_ingest_api grocery_complete_pipeline}"
# The DAG set a PROVISIONED slot runs by itself — infra/scripts/app-layer.sh's
# ARMED_DAGS, which its step 8 arms and its step 9 `provisioned` claim reads back
# (infra/slots.md § Armed DAGs). This harness has to leave the slot in the same
# state, because a cycle over a wiped metadata db recreates every `dag` row
# PAUSED (install.sh leaves them paused on purpose): whatever the cycle does not
# unpause stays unarmed, and `deploy.sh <vmid> --inspect` then reports
# `provisioned=no` on a slot that has just passed a full e2e cycle. Measured on
# test/107, 2026-11-28 23:29 ET — the rebuilt metadata db came back with six
# armed and grocery_freshness / airflow_metadata_maintenance /
# exec_report_s3_export still paused (t_dee9a636, the symptom of t_e8bf6977).
#
# The six the PIPELINE needs are armed at the top of phase 6, before the umbrella
# run is triggered. The other six are armed by phase 9, after the data exists,
# on purpose:
#   * grocery_freshness            — `dbt source freshness` every 6 hours plus the
#     ops.source_freshness_history writer (reads the SOURCE, records into the EDW)
#   * airflow_metadata_maintenance — 14-day bounded retention for the metadata
#     db's dag_version/serialized_dag tables (docs/metadata-db-retention.md)
#   * exec_report_s3_export        — the daily exec-dashboard CSV export to
#     s3://reports/exec-report/<date>/; it resolves the exec dashboard through
#     SUPERSET and reads the mart tables directly from the EDW
#   * support_complete_pipeline    — the support industry's umbrella
#     (`airflow/dags/support_complete_pipeline.py`, t_f0d87e47): readiness gate
#     → support_ingest_api → support_dbt → seed_support_dashboard, daily 04:00
#     UTC. It is the support chain's only schedule and it is armed on every
#     provisioned slot (infra's ARMED_DAGS went 11 -> 12 for it); before it,
#     the support pair below was armed but had no umbrella, so the support
#     marts went stale. The last task seeds Contact Center Operations after the
#     marts exist (t_e6470d88).
#   * support_ingest_api, support_dbt — the support industry's ingest + dbt pair.
#     Both are `schedule=None` (the umbrella above is their only trigger), so
#     for them "armed" means exactly "unpaused": a provisioned slot ships them
#     present and unpaused, and unpausing one mints no run at all (measured on
#     dev/106, 2026-12-07: support_dbt had 1 and support_ingest_api 5 `dag_run`
#     rows, every one `manual`, while grocery_freshness had 82 `scheduled`).
#     infra added them to its ARMED_DAGS in t_49217083 because the
#     `provisioned` claim is about the deploy's health, not about running the
#     support pipeline — so this list must carry them too or a cycle hands back
#     `provisioned=no`; they must stay armed now because the umbrella triggers
#     them with wait_for_completion=True (a paused child stalls the parent).
# Unpausing any of the four SCHEDULED ones at the TOP of phase 6 would mint its
# scheduler catch-up run against a wiped slot — no marts yet, and (before phase 7)
# no Superset dashboards — which is the red-run-at-birth class t_010b12d5 fixed
# for grocery_retention. Armed after phase 8 they run against a populated slot.
# (support_complete_pipeline's own first task is the source readiness gate, so
# the catch-up run minted on unpause waits for verisim-support's realtime state
# instead of racing its bootstrap.)
#
# Keep this list equal to infra's ARMED_DAGS: `e2e-testing/test-armed-dags.sh`
# asserts it against the recorded contract AND against infra's file when infra is
# on the host, and asserts that the phase-6 six plus ARM_ONLY_DAGS cover it
# exactly — so a DAG added on one side cannot go missing from the other quietly.
ARMED_DAGS="${ARMED_DAGS:-grocery_complete_pipeline grocery_dbt grocery_freshness \
grocery_ingest_api grocery_semantic_serve grocery_ops_volume grocery_retention \
airflow_metadata_maintenance exec_report_s3_export \
support_complete_pipeline support_ingest_api support_dbt}"
# The subset phase 9 arms — the six phase 6 does NOT arm (see above). The four
# SCHEDULED ones (grocery_freshness, airflow_metadata_maintenance,
# exec_report_s3_export, support_complete_pipeline) mint a scheduler catch-up run
# on unpause; phase 9 waits for that run and asserts its outcome, the way phase 6
# does for grocery_retention. support_complete_pipeline is the long one in that
# set (it runs a whole ingest + dbt chain; measured on prod/109 2026-12-19:
# ingest 7.0 min, dbt 0.8 min), which is why ARM_MAX_MIN below is 30 and not 10.
# The two support children are `schedule=None` and mint nothing, so phase 9 arms
# them WITHOUT waiting (ARM_NO_SCHEDULE_DAGS below): a wait on a name that never
# mints a run can only expire in the grace window and then report a false
# absence.
ARM_ONLY_DAGS="${ARM_ONLY_DAGS:-grocery_freshness airflow_metadata_maintenance \
exec_report_s3_export support_complete_pipeline support_ingest_api support_dbt}"
# Printed when the guard refuses because a layer is empty and not being rebuilt:
# point at the repair, not just at the symptom. One fresh full run rebuilds
# raw → staging → marts from the source (airflow/README.md, "Source Addressing").
REBUILD_HINT='docker exec airflow-apiserver airflow dags unpause -y grocery_complete_pipeline
docker exec airflow-apiserver airflow dags trigger grocery_complete_pipeline   # then re-run --verify'

for arg in "$@"; do
  case "$arg" in
    --no-wipe)  WIPE=false ;;
    --verify)   VERIFY_ONLY=true; WIPE=false ;;
    *) echo "unknown arg: $arg"; exit 2 ;;
  esac
done

# --- slot policy gate: an e2e is only for a slot whose ROLE says so ----------
# This harness wipes _conf, re-seeds Superset and triggers the pipeline. Pointing
# it at a prod-shaped slot looks exactly like a normal run until it is too late,
# so the slot's role decides — and infra/slots.yaml is the only place a role's
# policy is written down (`e2e: true|false`). This script runs ON the guest, which
# has no slots.yaml, so infra/scripts/deploy.sh leaves the answer beside its deploy
# state (/var/lib/data-lab/slot.json) on every deploy. $SLOT_E2E / $SLOT_ROLE
# override it, deliberately and visibly, for a slot that predates that file.
#
# Unknown identity is reported, not refused: every manual run on a slot deployed
# before this check existed would otherwise stop working, and the path a PR gate
# takes (deploy.sh) always writes the file.
SLOT_STATE="${SLOT_STATE_FILE:-/var/lib/data-lab/slot.json}"
SLOT_E2E="${SLOT_E2E:-}"; SLOT_ROLE="${SLOT_ROLE:-}"; SLOT_NAME="${SLOT_NAME:-}"
if [ -z "$SLOT_E2E" ] && [ -f "$SLOT_STATE" ]; then
  eval "$(python3 - "$SLOT_STATE" <<'PY'
import json, shlex, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    sys.exit(0)
for key, name in (("vmid", "SLOT_VMID"), ("name", "SLOT_NAME"), ("role", "SLOT_ROLE"), ("ip", "SLOT_IP")):
    if d.get(key) not in (None, ""):
        print("%s=%s" % (name, shlex.quote(str(d[key]))))
if d.get("e2e") is not None:
    print("SLOT_E2E=%s" % (1 if d["e2e"] else 0))
PY
)"
fi
# The slot's declared address, when nothing named one explicitly.
if [ -z "$IP_EXPLICIT" ] && [ -n "${SLOT_IP:-}" ]; then IP="$SLOT_IP"; fi
if [ "$SLOT_E2E" = "0" ]; then
  echo "REFUSED: slot ${SLOT_NAME:-?} has role '${SLOT_ROLE:-?}' with e2e: false in infra/slots.yaml."
  echo "         This is not an e2e target: full-cycle.sh wipes _conf, re-seeds Superset and"
  echo "         triggers the pipeline, and a prod-shaped slot must not be pointed at by a gate."
  echo "         Run the e2e on the slot whose role says e2e: true (staging/106, or pr/140-141)."
  echo "         (identity came from $SLOT_STATE; override deliberately with"
  echo "          SLOT_E2E=1 SLOT_ROLE=<role> if the recorded identity is wrong)"
  exit 2
fi
if [ -z "$SLOT_E2E" ]; then
  echo "NOTE: slot identity unknown (no $SLOT_STATE, no SLOT_E2E) — the e2e policy was NOT"
  echo "      checked. Deploy the slot with infra/scripts/deploy.sh to record its role."
else
  echo "slot: ${SLOT_NAME:-?} role=${SLOT_ROLE:-?} e2e=true ip=$IP (from $SLOT_STATE)"
fi

mkdir -p "$LOG_DIR"
exec > >(tee -a "$LOG_FILE") 2>&1

FAILED=""
# Set by phase_pipeline once the umbrella run ends `success`. Phase 9 (the arm)
# is gated on it: arming a slot whose data layer never got built would mint the
# scheduled-only DAGs' catch-up runs against empty marts and then report
# provisioned=yes over a failed cycle.
PIPELINE_OK=0
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED="$FAILED $1"; }

# --- helpers ---------------------------------------------------------------

airflow_token() {
  # The Airflow www password is generated per host since t_8bfb10c8 and lives in
  # airflow/.env (global.env -> global-env-sync.py). The `admin` fallback is the
  # pre-deploy value, which is what a slot that has not taken this change still
  # runs — the e2e suite must keep working there. Read from the file, never from
  # this script's own environment, so a stale shell export cannot mask a wrong
  # .env.
  local pw body
  pw="$(sed -n 's|^AIRFLOW_WWW_USER_PASSWORD=||p' "$DATALAB/airflow/.env" 2>/dev/null | head -1 | sed 's/[[:space:]]*#.*$//')"
  [ -n "$pw" ] || pw="admin"
  body="$(AF_PW="$pw" python3 -c 'import json,os; print(json.dumps({"username":"admin","password":os.environ["AF_PW"]}))')"
  curl -s -X POST "http://localhost:8080/auth/token" \
    -H "Content-Type: application/json" \
    -d "$body" |
    python3 -c 'import sys,json; print(json.load(sys.stdin).get("access_token",""))' 2>/dev/null
}

wait_http_ok() {  # wait_http_ok <url> [max_seconds] — 0 once the URL answers 2xx/3xx
  # A readiness gate for an HTTP service: poll until the endpoint answers, with
  # a ceiling so a service that never comes up is reported rather than waited on
  # forever. Replaces a fixed sleep in front of a service that had not finished
  # booting.
  #
  # Endpoint note (measured on test CT107, 2026-10-04, t_e348e37c): two of the
  # health URLs AGENTS.md documents do NOT exist on the running stack and answer
  # 404 — Airflow is /api/v2/monitor/health, not /health, and Superset is /health,
  # not /api/v1/health. A gate built on the documented URLs would have reported a
  # healthy stack as down and then failed the boot it was supposed to verify, so
  # the paths below are the measured ones. 404 counts as failure here (unlike the
  # phase-8 endpoint sweep, which tolerates it) because a 404 on a health URL is
  # precisely the wrong-path failure being guarded against.
  local url=$1 max=${2:-120} elapsed=0 code
  while [ "$elapsed" -lt "$max" ]; do
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$url" 2>/dev/null)
    case "$code" in
      2*|3*) return 0 ;;
    esac
    sleep 5; elapsed=$((elapsed + 5))
  done
  echo "  TIMEOUT after ${max}s: $url (last http_code=${code:-none})"
  return 1
}

wait_dag_run() {  # wait_dag_run <dag_id> <run_id> <max_minutes>
  local dag=$1 run=$2 max=$3 elapsed=0
  local tok state other rc line
  while [ $elapsed -lt $((max * 60)) ]; do
    tok=$(airflow_token)
    state=$(curl -s -H "Authorization: Bearer $tok" \
      "http://localhost:8080/api/v2/dags/$dag/dagRuns/$run" |
      python3 -c 'import sys,json; print(json.load(sys.stdin).get("state","unknown"))' 2>/dev/null)
    echo "  [$dag/$run] state=$state (${elapsed}s)"
    # Anything a SCHEDULER or hand trigger started while this run is queued/running
    # is phase 6 racing itself again (t_67bb60ef): name it by run_id here, so a
    # later "relation staging.stg_pos_transaction_items does not exist" is not left
    # as the only evidence of a concurrent dbt run. The cycle's OWN children (the
    # ingest/dbt runs its pipeline run starts) are excluded by run_type — see
    # competing_dag_runs.
    other=$(competing_dag_runs "$run"); rc=$?
    if [ "$rc" -eq 0 ] && [ -n "$other" ]; then
      while read -r line; do
        [ -z "$line" ] && continue
        case "$COMPETING_RUNS" in
          *"$line"$'\n'*) ;;
          *) COMPETING_RUNS="$COMPETING_RUNS$line"$'\n'
             echo "  RACE: $line is in flight while $dag/$run is $state — a run this cycle did not start, sharing the EDW" ;;
        esac
      done <<<"$other"
    fi
    [ "$state" = "success" ] && return 0
    [ "$state" = "failed" ] && return 1
    # 15s, not the 30 this used to sleep (t_e348e37c). Same 40m ceiling, so the
    # phase still cannot overrun; the shorter interval just resolves within 15s
    # of the run finishing instead of within 30s, and each poll is one cheap
    # authenticated GET. The RACE check rides this loop, so a competing run is
    # also noticed twice as promptly.
    sleep 15; elapsed=$((elapsed + 15))
  done
  echo "  TIMEOUT after ${max}m"
  return 1
}

# --- measurements ----------------------------------------------------------
# Marts are built by CREATE TABLE AS, which never feeds the per-table insert
# counters: pg_stat_user_tables.n_live_tup / n_tup_ins stay 0 and
# pg_class.reltuples stays -1 until an explicit ANALYZE. A stats-based count
# therefore reports "0 populated marts" on a perfectly healthy EDW (dev,
# 2026-09-21: 0 reported vs 42 actually populated) — the gate has to look at
# the rows. Bounded probe: `select 1 ... limit 1` is O(1) per relation.
#
# Both layers are measured ONCE per run (measure_edw) because the at-rest guard
# and the data gates have to agree on the same numbers: the guard refuses on
# exactly the states the gates would FAIL on (same thresholds), and two separate
# probes could straddle the start of a rebuild and describe two different
# platforms — the confusion this guard exists to prevent.
RAW_ROWS_MIN=100000   # at or below this the raw layer counts as "empty-ish"
MART_RELS_MIN=42      # fewer populated mart relations than this = marts not built
RAW_ROWS=0
MART_TOTAL=0
MART_POP=0
MART_EMPTY=""              # names of the mart relations that hold no rows; "" = none
MART_PROBE_ANSWERED=false  # false = the mart probe returned NOTHING (not "0 marts")
EDW_MEASURED=false

raw_rows() {
  # Rows written into raw_*, from the live-tuple estimate. raw_* is loaded by
  # COPY/INSERT, which IS counted by n_live_tup, so the estimate is usable there
  # (9,429,746 estimate vs 9,431,972 exact on dev, 0.02% off a 100k threshold).
  # Prints "" (treated as 0) when the EDW is unreadable.
  docker exec postgres psql -U postgres -d grocery -tAc \
    "select coalesce(sum(n_live_tup),0) from pg_stat_user_tables where schemaname like 'raw_%'" 2>/dev/null |
    tr -d ' \r\n'
}

marts_populated() {
  # "<mart relations>|<populated>|<names of the empty ones>"; "" when postgres
  # does not answer (the caller must not read that as "0 marts" — see
  # measure_edw / mart_gate).
  #
  # The probe asks whether query_to_xml's document is EMPTY, never what xpath()
  # makes of it. A populated relation answers `<row xmlns:xsi="…"><n>1</n></row>`,
  # an EMPTY relation answers the empty string — and xpath() against that empty
  # string RAISES ("could not parse XML document / DETAIL: Document is empty"),
  # which the `2>/dev/null` below then hides. One empty `mart.*` relation
  # therefore aborted the whole measurement: the gate lost the count AND the
  # list of empty relations, printed "0 of 0 populated marts (empty: unknown)",
  # and read a stray empty relation as "the mart schema does not exist" — the
  # same misdiagnosis the row probe (19a6990) was introduced to end. Measured on
  # dev (pve2 106, PostgreSQL 18.6), 2026-09-21:
  #   42|42|(none)                    healthy instance
  #   43|42|zz_probe_empty_tmp        with one transiently empty relation
  # (Same form as infra's scripts/app-layer.sh mart_probe — keep them in step.)
  docker exec postgres psql -U postgres -d grocery -tAc "
with mart_rels as (
  select c.relname,
         coalesce(query_to_xml(format('select 1 as n from mart.%I limit 1', c.relname),
                               false, true, '')::text, '') as doc
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
   where n.nspname = 'mart'
     and c.relkind = 'r'
)
select count(*)::text
       || '|' || (count(*) filter (where doc <> ''))::text
       || '|' || coalesce(string_agg(relname, ' ' order by relname) filter (where doc = ''), '(none)')
  from mart_rels;" 2>/dev/null | tr -d '\r' | head -1 || true
}

measure_edw() {
  # Fills RAW_ROWS / MART_TOTAL / MART_POP / MART_EMPTY / MART_PROBE_ANSWERED
  # once per run.
  [ "$EDW_MEASURED" = true ] && return 0
  local marts
  RAW_ROWS=$(raw_rows)
  RAW_ROWS="${RAW_ROWS:-0}"
  marts=$(marts_populated)
  # An empty answer is not a count: it is the probe failing to read the schema
  # (postgres down, mart schema unreadable). Keep the two apart so the gate can
  # say which state it saw instead of reporting a measurement it never took.
  MART_PROBE_ANSWERED=true; [ -n "$marts" ] || MART_PROBE_ANSWERED=false
  IFS='|' read -r MART_TOTAL MART_POP MART_EMPTY <<<"$marts"
  case "${MART_TOTAL:-}" in ''|*[!0-9]*) MART_TOTAL=0 ;; esac
  case "${MART_POP:-}"   in ''|*[!0-9]*) MART_POP=0 ;; esac
  [ "${MART_EMPTY:-}" = "(none)" ] && MART_EMPTY=""   # "" = no empty relation
  EDW_MEASURED=true
}

mart_gate() {
  # 8b's mart half: did the mart layer actually get rows? The four states are
  # reported apart on purpose — "some relation is empty" and "nothing was
  # measured" must not read the same, and a partially built mart set is the
  # interesting one, so its empty relations are NAMED rather than counted.
  if [ "$MART_PROBE_ANSWERED" != true ]; then
    fail "the mart probe returned nothing: the mart relations could not be read (postgres or the schema is unreadable) — no count was taken, so this does not say the marts are empty"
  elif [ "$MART_TOTAL" -eq 0 ]; then
    fail "no mart relations exist at all (the mart schema holds no tables) — that is a missing mart layer, not a partially built one"
  elif [ "$MART_POP" -ge "$MART_RELS_MIN" ]; then
    pass "$MART_RELS_MIN marts populated ($MART_POP/$MART_TOTAL mart relations hold rows${MART_EMPTY:+; empty: $MART_EMPTY})"
  else
    fail "only $MART_POP of $MART_TOTAL populated marts (empty: ${MART_EMPTY:-(none)})"
  fi
}

# --- at-rest guard ---------------------------------------------------------
# A data verdict is only meaningful when nothing is mutating the EDW. Marts
# legitimately do not exist until `transform` finishes, so a gate that runs
# mid-pipeline reports the run's own progress back as a data failure — observed
# 2026-09-20: "FAIL only 0 populated marts" + "18 charts missing query_context"
# on a healthy instance, which sent the operator hunting a bug that did not
# exist for ~20 minutes. Refuse (EXIT_CANNOT_VERIFY) instead of inventing one.
#
# Source of truth is the Airflow metadata db (postgres/airflow), not the REST
# API: it stays readable while the API server is busy or down, and it is the
# same store the scheduler consults to decide what is still running.

inflight_dag_runs() {  # [exclude_run_id]
  # Prints "<dag_id> <run_id> <state>" per in-flight tracked run.
  # rc 0 = read ok (possibly no rows); rc 2 = status UNKNOWN — an unreadable
  # state store is not the same as "at rest", so it must not yield a verdict.
  # An optional run_id is excluded (the cycle's own run, while it is in flight).
  local rows out
  rows=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select dag_id || ' ' || run_id || ' ' || state from dag_run where state in ('running','queued')" 2>/dev/null) || return 2
  out=$(printf '%s\n' "$rows" | grep -E "^($(echo "$TRACKED_DAGS" | tr ' ' '|')) " || true)
  if [ -n "${1:-}" ]; then
    out=$(printf '%s\n' "$out" | awk -v x="$1" 'NF && $2 != x')
  fi
  [ -n "$out" ] && printf '%s\n' "$out"
  return 0
}

# --- phase-6 slot drain ----------------------------------------------------
# Why phase 6 drains the slot before triggering (t_67bb60ef, 2026-09-21):
# unpausing grocery_complete_pipeline on a freshly reseeded metadata db makes the
# scheduler create its CATCH-UP run for the most recent schedule slot
# (`0 */6 * * *`, already in the past) — and the DAG is max_active_runs=1, so the
# cycle's own run merely queues behind it. That wait is not harmless: the catch-up
# run does the same ingest+dbt work, and grocery_dbt carries retries=1 /
# retry_delay=2m, so one of its failed dbt tasks comes BACK while the cycle's own
# run is in its transform. Two grocery_dbt runs in flight drop/recreate staging
# relations under each other — 2026-09-21 20:58:13 UTC, t_0f50c0ab's cycle: its
# transform died on `relation "staging.stg_pos_transaction_items" does not exist`
# 32 s after its own staging task had created it. The verdict then describes the
# scheduler, not the code under test.
#
# So phase 6 waits for the slot to come to rest before triggering, logging every
# run_id it waited on and the state each of them ENDED in (so a reader can tell a
# drained slot from a clean one). The clear verdict has to SURVIVE DRAIN_SETTLE_S:
# the scheduler creates the catch-up run a few seconds after the unpause, so an
# instantaneous "nothing in flight" would race exactly the run this exists to
# avoid.
# >>> phase-6 slot drain (extracted verbatim by test-full-cycle-drain.sh) >>>

DRAIN_POLL_S="${DRAIN_POLL_S:-15}"      # poll interval, seconds
DRAIN_SETTLE_S="${DRAIN_SETTLE_S:-90}"  # the slot must stay clear this long; must
                                        # exceed unpause → catch-up-created latency
DRAIN_MAX_MIN="${DRAIN_MAX_MIN:-45}"    # give up (and fail phase 6) after this
                                        # 20 was too short: on a virgin metadata
                                        # db the catch-up run is the WHOLE pipeline
                                        # (ingest ~5-6m + staging ~1m + intermediate
                                        # ~2m + marts ~6-8m + tests ~3-4m), measured
                                        # 2026-10-25 on test/107 at 18m19s before
                                        # the cap fired, and on dev/106's 27M-row
                                        # source it is longer still (85m ingest
                                        # alone). A cap that expires during the
                                        # thing it is waiting for fails a phase for
                                        # a reason that is not a defect in the code
                                        # under test — so it must exceed one full
                                        # pipeline by a wide margin.

DRAINED_RUN_IDS=""                      # run_ids this drain waited on ("a b c")
COMPETING_RUNS=""                       # runs seen while the cycle's own run ran

run_rows() {  # run_rows <run_id>... -> "<dag_id> <run_id> <state> end=<ts|->"
  # A run that left the in-flight set has to be shown to have ENDED, not to have
  # vanished: `success`/`failed` is what makes a retry impossible.
  local list="" r
  for r in "$@"; do
    [ -z "$r" ] && continue
    list="$list,'$(printf '%s' "$r" | sed "s/'/''/g")'"
  done
  [ -z "$list" ] && return 0
  docker exec postgres psql -U postgres -d airflow -tAc \
    "select dag_id || ' ' || run_id || ' ' || state || ' end=' || coalesce(end_date::text,'-')
       from dag_run where run_id in (${list#,}) order by start_date" 2>/dev/null | tr -d '\r'
}

drain_slot() {  # rc 0 = no tracked run in flight (settled); 1 = gave up/unreadable
  local runs rc now elapsed line rid new
  local started last_tick clear_since=-1 seen=""
  started=$(date +%s); last_tick=$started
  while :; do
    runs=$(inflight_dag_runs); rc=$?
    now=$(date +%s); elapsed=$((now - started))
    if [ "$rc" -eq 2 ]; then
      echo "  DRAIN: airflow metadata db unreadable — cannot tell whether the slot is clear"
      return 1
    fi
    if [ -z "$runs" ]; then
      if [ "$clear_since" -lt 0 ]; then
        clear_since=$now
        echo "  DRAIN: no tracked run in flight (${elapsed}s) — confirming a clear slot for ${DRAIN_SETTLE_S}s"
      fi
      if [ $((now - clear_since)) -ge "$DRAIN_SETTLE_S" ]; then
        if [ -z "$DRAINED_RUN_IDS" ]; then
          echo "  DRAIN: slot clear — nothing was in flight (clean slot, no run drained)"
        else
          echo "  DRAIN: slot clear after ${elapsed}s — drained run_id(s): $DRAINED_RUN_IDS"
          echo "  DRAIN: how the drained run(s) ended:"
          run_rows $DRAINED_RUN_IDS | sed 's/^/         /'
        fi
        return 0
      fi
      sleep "$DRAIN_POLL_S"
      continue
    fi
    clear_since=-1
    new=0
    while read -r line; do
      [ -z "$line" ] && continue
      case "$seen" in
        *"$line"$'\n'*) ;;                          # this dag/run/state was already reported
        *) seen="$seen$line"$'\n'; new=1
           echo "  DRAIN: waiting on $line (${elapsed}s)" ;;
      esac
      rid=${line#* }; rid=${rid%% *}                # "<dag_id> <run_id> <state>" → run_id
      case " $DRAINED_RUN_IDS " in
        *" $rid "*) ;;
        *) DRAINED_RUN_IDS="${DRAINED_RUN_IDS:+$DRAINED_RUN_IDS }$rid" ;;
      esac
    done <<<"$runs"
    if [ "$new" -eq 0 ] && [ $((now - last_tick)) -ge 60 ]; then
      last_tick=$now
      echo "  DRAIN: still waiting (${elapsed}s): $(printf '%s ' $runs)"
    fi
    if [ "$elapsed" -ge $((DRAIN_MAX_MIN * 60)) ]; then
      echo "  DRAIN: TIMEOUT after ${DRAIN_MAX_MIN}m — the slot never came to rest:"
      printf '%s\n' "$runs" | sed 's/^/         /'
      return 1
    fi
    sleep "$DRAIN_POLL_S"
  done
}

competing_dag_runs() {  # [exclude_run_id] -> "<dag_id> <run_id> <state> (<run_type>)"
  # The runs a cycle must still worry about once it is under way: ones the
  # SCHEDULER (or a hand trigger) started — never the ingest/dbt runs the cycle's
  # own pipeline run starts. Airflow 3 records which is which in dag_run.run_type:
  # a run a pipeline task started is `operator_triggered`, while a timetable run
  # and a REST-triggered one are not (measured on 3.1.3, 2026-09-21 — the
  # scheduler's catch-up run is `scheduled`, the cycle's own children are
  # `operator_triggered`). This filter is not cosmetic: the first live run of this
  # drain (22:41:14, t_67bb60ef) matched on dag_run rows alone and duly reported
  # the cycle's OWN grocery_dbt child as a competing run — a WARN on every healthy
  # cycle, which is how a warning stops being read.
  local exclude="${1:-}" excl="" dags rows
  [ -n "$exclude" ] && excl=" and run_id <> '$(printf '%s' "$exclude" | sed "s/'/''/g")'"
  dags=$(printf "'%s'," $TRACKED_DAGS | sed 's/,$//')  # word-split on purpose
  rows=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select dag_id || ' ' || run_id || ' ' || state || ' (' || run_type || ')'
         from dag_run
        where state in ('running','queued')
          and run_type is distinct from 'operator_triggered'
          and dag_id in ($dags)$excl" 2>/dev/null) || return 2
  printf '%s\n' "$rows" | grep -E '.' || true
}
# <<< phase-6 slot drain <<<

last_load_run() {
  # Prints "<dag_id> <run_id> <state>" for the most recent ENDED run of a load
  # DAG (LOAD_DAGS: the ingest and the umbrella pipeline); "" when none has ended
  # yet. rc 0 = read ok; rc 2 = state store UNREADABLE (same contract as
  # inflight_dag_runs — unknown is not "the last load succeeded").
  #
  # "Ended" = success|failed. A run that is still running/queued is the in-flight
  # guard's business and is refused before this is consulted, so filtering on
  # terminal states keeps this a question about a load that has finished — the
  # one that emptied or failed to refill the raw layer.
  local dags rows
  dags=$(printf "'%s'," $LOAD_DAGS | sed 's/,$//')  # word-split on purpose
  rows=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select dag_id || ' ' || run_id || ' ' || state from dag_run
        where state in ('success','failed') and dag_id in ($dags)
        order by id desc limit 1" 2>/dev/null) || return 2
  printf '%s' "$rows" | tr -d '\r' | grep -E "^($(echo "$LOAD_DAGS" | tr ' ' '|')) " || true
}

superset_seed_in_flight() {
  # A re-seed rewrites slices (datasource_id/query_context), so mid-seed the
  # chart gates are exactly as meaningless as mid-pipeline mart counts.
  case "$(docker inspect superset-setup --format '{{.State.Status}}' 2>/dev/null)" in
    running|created|restarting) return 0 ;;
    *) return 1 ;;
  esac
}

refuse_verify() {  # refuse_verify <headline> <detail> [hint commands]
  # Records the refusal for phase_verify, which owns the exit code: a refusal
  # only stands in for a verdict that was never produced, so it must not turn a
  # phase that already failed into exit 3.
  VERIFY_REFUSAL="$1"
  echo
  echo "REFUSED: $1"
  [ -n "${2:-}" ] && echo "  $2"
  echo "  No data verdict was produced — marts and charts are only assessable on a"
  echo "  platform that is at rest and has been loaded. Inspect / wait with:"
  if [ -n "${3:-}" ]; then
    printf '%s\n' "$3" | sed 's/^/      /'
  else
    echo "      docker exec postgres psql -U postgres -d airflow -tAc \\"
    echo "        \"select dag_id, run_id, state from dag_run where state not in ('success','failed')\""
  fi
}

verify_at_rest() {
  # 0 = safe to emit a data verdict; EXIT_CANNOT_VERIFY = refused.
  local runs rc
  runs=$(inflight_dag_runs); rc=$?
  if [ "$rc" -eq 2 ]; then
    refuse_verify "pipeline status unknown — cannot verify" \
      "postgres/airflow dag_run is unreadable (metadata db or container down)"
    return "$EXIT_CANNOT_VERIFY"
  fi
  if [ -n "$runs" ]; then
    echo "$runs" | sed 's/^/      in flight: /'
    refuse_verify "pipeline in flight — cannot verify" \
      "$(printf '%s\n' "$runs" | grep -c .) run(s) running/queued for: $(echo "$TRACKED_DAGS" | tr ' ' ', ')"
    return "$EXIT_CANNOT_VERIFY"
  fi
  if superset_seed_in_flight; then
    refuse_verify "superset re-seed in flight — cannot verify" \
      "container superset-setup has not finished (dashboard slices still being rewritten)"
    return "$EXIT_CANNOT_VERIFY"
  fi

  # Recovery window. The raw layer is derived data: the documented repair for an
  # excess is `drop schema raw_* cascade` followed by a full pipeline run
  # (airflow/README.md, "Source Addressing"). Between the drop and the rebuild
  # there is NO run in flight, so the checks above pass and the gate then reports
  # the platform's own recovery back as data findings. Observed on dev
  # 2026-09-21: grocery_ingest_api run t7c88f2f9-verify2 ended `failed` at
  # 23:56:00, the raw layer had been dropped, --verify landed at 23:56:32 (32s
  # later, no run in flight) and printed "raw empty-ish (0)", "only 0 of 0
  # populated marts" and four unreadable parities; the rebuild (verify3) only
  # started at 23:57:12. Dropped + not rebuilt = "the platform is recovering";
  # an empty layer behind a SUCCESSFUL load is a data finding and still FAILs.
  measure_edw
  if [ "$RAW_ROWS" -le "$RAW_ROWS_MIN" ] || [ "$MART_POP" -lt "$MART_RELS_MIN" ]; then
    local last lrc state
    last=$(last_load_run); lrc=$?
    if [ "$lrc" -eq 2 ]; then
      refuse_verify "pipeline status unknown — cannot verify" \
        "postgres/airflow dag_run is unreadable (metadata db or container down), and the raw layer is empty ($RAW_ROWS rows, $MART_POP/$MART_TOTAL marts hold rows)"
      return "$EXIT_CANNOT_VERIFY"
    fi
    if [ -z "$last" ]; then
      refuse_verify "no load has succeeded yet — cannot verify" \
        "raw holds $RAW_ROWS rows and $MART_POP/$MART_TOTAL marts hold rows, and no $(echo "$LOAD_DAGS" | tr ' ' '/') run has ever ended: nothing has loaded this platform yet (or it was just wiped)" \
        "$REBUILD_HINT"
      return "$EXIT_CANNOT_VERIFY"
    fi
    state="${last##* }"
    if [ "$state" != "success" ]; then
      refuse_verify "raw layer mid-rebuild / last load did not succeed — cannot verify" \
        "raw holds $RAW_ROWS rows and $MART_POP/$MART_TOTAL marts hold rows; the last load ended: $last — i.e. the raw layer was dropped and not rebuilt yet, or the load failed. Re-run the pipeline, then verify." \
        "$REBUILD_HINT"
      return "$EXIT_CANNOT_VERIFY"
    fi
  fi

  echo "  at-rest check: ok (no tracked pipeline DAG run in flight)"
  return 0
}

# --- phases ---------------------------------------------------------------

phase_stop() {
  echo "=== Phase 1: STOP ==="
  (cd "$DATALAB" && bash stop.sh) || { fail "stop"; return; }
  pass "stop"
}

phase_wipe() {
  echo "=== Phase 2: WIPE conf ==="
  [ "$WIPE" = false ] && { echo "skipped (--no-wipe)"; return; }
  rm -rf "$DATALAB/_conf" || { fail "wipe"; return; }
  pass "wipe"
}

phase_reseed() {
  echo "=== Phase 3: RESEED (generate-secrets + init) ==="
  # --no-wipe means "this slot is LIVE": _conf/ holds the EDW, and the credentials
  # in global.env are the ones the RUNNING Postgres role and MinIO hold — neither
  # follows the file. generate-secrets.sh's default behaviour rotates any value
  # that equals a published default, which on such a slot rewrites
  # POSTGRES_PASSWORD / S3_* in global.env while pg_authid keeps the old one, and
  # phase 4 fails its own EDW assertion (t_4a1a8fe2, measured on dev/106:
  # len 8 -> 32 and then "EDW CREDENTIAL: FAIL — POSTGRES_PASSWORD does not open
  # database grocery"). So a live slot asks for --no-rotate: absent keys are still
  # filled, published defaults are KEPT.
  #
  # The deciding fact is not the flag but whether anything live EXISTS. A
  # --no-wipe run over a missing or EMPTY _conf/ has no credential to preserve, so
  # it takes the ordinary path and generates fresh secrets — that is the
  # "start over without deleting the databases" repair, and it must not go quiet.
  local gen_flag=""
  if [ "$WIPE" = false ] && [ -n "$(ls -A "$DATALAB/_conf" 2>/dev/null)" ]; then
    gen_flag="--no-rotate"
    # The harness and the generator have to be the SAME tree. An older
    # generate-secrets.sh has no argument parsing at all: it would take the flag
    # as noise, run its rotation branch over the live slot, and the harness would
    # report a pass — which is precisely the defect this phase exists to prevent,
    # just moved one layer down. Refuse rather than trust the flag was honoured.
    if ! grep -q -- '--no-rotate' "$DATALAB/generate-secrets.sh" 2>/dev/null; then
      fail "generate-secrets (this slot's copy predates --no-rotate, so it would ignore the flag and rotate the live EDW/MinIO credentials — refresh the slot tree to the harness commit first)"
      return
    fi
    echo "  live _conf/ present (--no-wipe): generate-secrets.sh --no-rotate"
    echo "  (fills absent keys only — a published default is kept, not rotated;"
    echo "   a half-present object-storage root pair is refused, exit 4, nothing written)"
  else
    echo "  no live _conf/ to preserve: generate-secrets.sh (fresh secrets)"
  fi
  (cd "$DATALAB" && bash generate-secrets.sh ${gen_flag:+"$gen_flag"}) \
    || { fail "generate-secrets"; return; }
  # init.sh refuses to delete a non-empty _conf/ without a TTY — it answers its
  # own prompt with NO and KEEPS the existing directories — so on a live slot this
  # only re-seeds the tree's config copies and leaves the databases alone.
  (cd "$DATALAB" && bash init.sh) || { fail "init"; return; }
  pass "reseed"
}

phase_start() {
  echo "=== Phase 4: START ==="
  # A slot whose global.env still carried the committed `registry.invalid` sentinel
  # could not pull the minio images, and this used to be reported as "start (some
  # stacks)" — the same verdict as a stack that is genuinely down (t_4188a74d). The
  # two are not the same thing: one is missing configuration, the other is a
  # platform defect. Name the configuration gap instead, before anything starts.
  #
  # 261209 (t_2c9dfdd8): the objectstore stack has no sentinel — both of its images
  # are public digests — so this now matches nothing on a correct tree. The check
  # stays until the registry apparatus is removed: it is harmless (an empty match)
  # and it is still the right diagnosis if any stack ever renders a sentinel again.
  local sentinel
  sentinel="$(cd "$DATALAB" && docker compose -f objectstore/compose.yaml config --images 2>/dev/null \
              | grep -E '(^|/)registry\.invalid/' || true)"
  if [ -n "$sentinel" ]; then
    fail "start (a stack's registry HOST is the committed sentinel — this slot's global.env is not configured)"
    printf '%s\n' "$sentinel" | sed 's/^/      /'
    echo "      The images are not missing: the registry HOST is unset on this slot."
    echo "      Set the variable the ref interpolates, sync it, then re-run the cycle:"
    echo "          (cd $DATALAB && python3 global-env-sync.py)"
    echo "      See docs/image-pins.md ('--online probes the host the environment supplies')."
    return
  fi
  (cd "$DATALAB" && bash start.sh --continue-on-error) || fail "start (some stacks)"
  # start.sh now gates on postgres readiness itself (t_e348e37c), so by the time
  # it returns postgres is accepting connections with its databases present.
  # What is left here is the CONTAINERS that start.sh does not gate on, and it
  # asks the same question as before — is each one running? — except that it now
  # waits for the answer instead of sleeping 15s and hoping. The old sleep was
  # both too short (a slow image can still be starting) and too long (it delayed
  # a phase that had nothing to wait for).
  local max_s=${START_MAX_S:-180} elapsed=0 c missing state
  while [ "$elapsed" -lt "$max_s" ]; do
    missing=""
    for c in postgres verisim-grocery airflow-apiserver airflow-worker superset; do
      state=$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null) || state=""
      [ "$state" = true ] || missing="$missing $c"
    done
    [ -z "$missing" ] && break
    sleep 5; elapsed=$((elapsed + 5))
  done
  if [ -n "$missing" ]; then
    fail "start containers not running after ${max_s}s:$missing"
    return
  fi
  # `docker inspect` on a running container proves the process is alive, not that
  # the service inside answers. Airflow's API server in particular keeps its
  # container up while /auth/token 503s during startup, and phase 6 cannot
  # trigger a DAG until it answers — so gate on the real endpoint before moving
  # on, or phase 6 fails at "airflow auth" for a boot that is merely young.
  # See the endpoint note on the helper below for why this is
  # /api/v2/monitor/health and not /health.
  if ! wait_http_ok "http://localhost:8080/api/v2/monitor/health" ${AIRFLOW_READY_MAX_S:-300}; then
    fail "start airflow API did not become healthy"
    return
  fi
  pass "start"
}

phase_backfill() {
  echo "=== Phase 5: VERISIM BACKFILL ==="
  # Poll interval is 10s, not the 30 this used to sleep (t_e348e37c). The wait is
  # bounded by the same 15m ceiling either way, so the shorter interval only
  # costs a few cheap COUNT(*) probes — it makes the phase END sooner once the
  # threshold is crossed, and makes a stalled backfill show its number sooner
  # instead of three minutes later.
  local max=15 elapsed=0 n
  while [ $elapsed -lt $((max * 60)) ]; do
    n=$(docker exec verisim-grocery psql -U verisim -d grocery -tAc \
        "select count(*) from pos.transactions" 2>/dev/null || echo 0)
    echo "  source txns=$n (${elapsed}s)"
    if [ "${n:-0}" -gt 50000 ]; then pass "backfill ($n txns)"; return; fi
    sleep 10; elapsed=$((elapsed + 10))
  done
  fail "backfill (only ${n:-0} txns after ${max}m)"
}

phase_pipeline() {
  echo "=== Phase 6: PIPELINE (ingest + dbt via Airflow) ==="
  local tok
  tok=$(airflow_token)
  [ -z "$tok" ] && { fail "airflow auth"; return; }
  # Unpause + trigger full pipeline on the empty EDW → full backfill pull
  # These six are the pipeline chain and the housekeeping DAGs the cycle drives.
  # The REST of ARMED_DAGS (grocery_freshness, airflow_metadata_maintenance,
  # exec_report_s3_export, and the schedule=None support pair) is deliberately NOT
  # armed here: the three scheduled ones would fire their catch-up runs against a
  # wiped slot — no marts, no Superset dashboards. Phase 9 arms them once the data
  # exists, and reads the whole set back. (t_dee9a636, t_49217083)
  # ⚠ This body is ONE single-quoted argument. An apostrophe inside it ends the
  # string early: bash then passes the remaining lines as extra argv to `bash -c`
  # instead of executing them, silently. That is not theoretical — t_f4bd4e9b
  # measured it on test/107: one possessive apostrophe cut the body after the
  # third unpause, so grocery_retention and grocery_semantic_serve stayed paused
  # while the phase reported nothing worse than `line 711: ambiguous redirect`, and
  # the umbrella pipeline would then block on a `serve` task whose DAG could never
  # run. Keep possessives out of this block (rephrase, or write "the X of Y").
  # `e2e-testing/test-harness-quoting.sh` enforces that rule offline: it scans
  # every *.sh in the repo and fails on a possessive inside a single-quoted
  # `bash -c` body, or on prose after the closing quote, so a re-introduced one
  # cannot reach a slot.
  docker exec airflow-apiserver bash -c '
    airflow dags unpause -y grocery_complete_pipeline >/dev/null 2>&1
    airflow dags unpause -y grocery_dbt >/dev/null 2>&1
    airflow dags unpause -y grocery_ingest_api >/dev/null 2>&1
    # The volume recorder (t_5a0dbd70) must be armed by the cycle, not by hand: it is
    # what makes "how much data are we generating" a measurement, and a cycle that
    # leaves it paused produces an EDW whose volume history starts whenever somebody
    # noticed. It is hourly and independent of the pipeline chain, so it adds no load
    # to the phases below (one 10-second count sweep per hour).
    airflow dags unpause -y grocery_ops_volume >/dev/null 2>&1
    # Retention (t_6159aa95): the DAG now deletes from BOTH the raw layer and the
    # source DB on a schedule, so a cycle that leaves it paused tests a slot whose
    # policy never runs — and the source half is the half a reseed cannot recover
    # without a fresh backfill.
    #
    # IT DOES NOT DELETE NOTHING. That was the claim in this comment and it was wrong
    # twice (measured on test/107, 2026-11-15, fresh wipe + cycle; t_010b12d5):
    #
    #   * the verisim SEED is deeper than the policy — pos.transactions came back
    #     at 2026-10-02 (45 days), pos.price_history at 2026-08-17 (91 days) — so
    #     a `--days 32` plan on that slot held 40,381 rows across 29 relations;
    #   * the windows are 32 EDW / 31 source, not 30/31: the EDW must stay one day
    #     ABOVE the source (MIN_EDW_OVER_SOURCE_DAYS) or the ingest re-creates a
    #     child whose parent the policy dropped (docs/RETENTION.md).
    #
    # Two things follow, and the phases below are built around them:
    #
    #   * `grocery_retention` is in TRACKED_DAGS, so phase 6 DRAINS its catch-up
    #     run BEFORE triggering the pipeline run this cycle starts. Unpausing a
    #     scheduled DAG runs it NOW, and on a wiped slot "now" is minutes before
    #     the ingest has created the raw layer it reads — which is how every
    #     fresh provision got one red run at birth. Serialised, the EDW half
    #     legitimately reports "nothing to do yet" (docs/RETENTION.md §4) and
    #     the source half trims the pre-policy band the seed created.
    #   * after both halves have run the EDW holds one policy-band day MORE than
    #     the source by construction, so 8b-ii compares the two layers inside the
    #     window they both still hold instead of on total counts.
    airflow dags unpause -y grocery_retention >/dev/null 2>&1
    # The semantic serve child (t_8ce57e40) must be armed for the same reason the two
    # chain children above are, only more so: a PAUSED DAG does not execute a triggered
    # DagRun, so the `serve` task of the umbrella would block in wait_for_completion
    # until its 20-minute execution_timeout and fail the pipeline run of this cycle.
    # Measured on
    # CT107 2026-11-22: is_paused=t left the triggered run `queued` for 40 s; the same
    # run reached `success` 90 s after the unpause (24 specs; the row count tracks the
    # loaded days, so it is not quoted here).
    airflow dags unpause -y grocery_semantic_serve >/dev/null 2>&1'
  # Unpausing on a fresh metadata db hands the slot a scheduler-created catch-up
  # run (see the phase-6 slot drain above). Drain whatever it created BEFORE
  # triggering the cycle's own run: two concurrent pipeline/dbt runs on one EDW
  # is what killed t_0f50c0ab's cycle, and the 40-min cap below is for OUR run —
  # it must not be spent queued behind someone else's.
  if ! drain_slot; then
    fail "pipeline (slot never came to rest — see the DRAIN lines above)"
    return
  fi
  # The retention catch-up run is the birth defect this phase now proves fixed
  # (t_010b12d5): unpausing a scheduled DAG runs it NOW, and on a wiped slot that
  # is before the ingest has created the raw layer it reads — it used to die at
  # `plan` with `UndefinedTable: relation "raw_pos.transactions" does not exist`
  # and red the slot on every fresh provision. It is drained above so it cannot
  # overlap this phase's pipeline run; its OUTCOME is asserted here, because a
  # drained run that ended red is a defect in the code under test, not a
  # scheduling detail. Absence is a NOTE, not a failure: whether the scheduler
  # mints a catch-up run on unpause is Airflow's business, and the cycle still
  # has to produce its data verdict either way.
  local ret_rows ret_states
  ret_rows=$(run_rows $DRAINED_RUN_IDS | grep '^grocery_retention ' || true)
  if [ -z "$ret_rows" ]; then
    echo "  NOTE: no grocery_retention catch-up run was drained — the scheduler"
    echo "        minted none on unpause, so this cycle did not exercise it"
  else
    printf '%s\n' "$ret_rows" | sed 's/^/  retention: /'
    ret_states=$(printf '%s\n' "$ret_rows" | awk '{print $3}' | sort -u | tr '\n' ' ')
    if [ "$ret_states" = "success " ]; then
      pass "retention catch-up run green"
    else
      fail "retention catch-up run ended $ret_states"
    fi
  fi
  curl -s -X POST "http://localhost:8080/api/v2/dags/grocery_complete_pipeline/dagRuns" \
    -H "Authorization: Bearer $tok" -H "Content-Type: application/json" \
    -d "{\"logical_date\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\", \"dag_run_id\": \"$RUN_TAG\"}" \
    -o "$LOG_DIR/trigger.json"
  grep -q '"queued"\|"running"' "$LOG_DIR/trigger.json" || { fail "pipeline trigger"; return; }
  if wait_dag_run grocery_complete_pipeline "$RUN_TAG" 40; then
    pass "pipeline"
    PIPELINE_OK=1
  else
    # Fallback: run_marts may be the only failure — surface it clearly, still FAIL
    echo "  last dbt log tail:"
    tail -5 "$DATALAB/airflow/dbt/grocery/logs/dbt.log" 2>/dev/null | tr -d '\000' | sed 's/^/    /'
    fail "pipeline run"
  fi
  # A run that appeared while the cycle's own run was in flight is the race this
  # phase drains against. It is reported by run_id (the RACE lines above carried
  # the moment it was seen) instead of being left to surface as an unexplained
  # dbt error — but it is a WARNING, not a phase failure: the cycle's own run
  # still answered for itself, and a scheduler boundary crossing is not a defect
  # in the code under test.
  if [ -n "$COMPETING_RUNS" ]; then
    echo "  WARN: competing run(s) appeared while the cycle's run was in flight —"
    echo "        the drain did not hold. Data read from this run is suspect:"
    printf '%s\n' "$COMPETING_RUNS" | sed 's/^/         /'
  fi
}

phase_seed_superset() {
  echo "=== Phase 7: SUPERSET SEED ==="
  docker rm superset-setup 2>/dev/null >/dev/null
  docker compose -f "$DATALAB/superset/compose.yaml" up -d --force-recreate superset-setup >/dev/null 2>&1
  local i
  for i in $(seq 1 40); do
    [ "$(docker inspect superset-setup --format '{{.State.Status}}' 2>/dev/null)" = "exited" ] && break
    sleep 10
  done
  local code fails
  code=$(docker inspect superset-setup --format '{{.State.ExitCode}}' 2>/dev/null)
  fails=$(docker logs superset-setup 2>&1 | grep -cE "✗" || true)
  echo "  superset-setup exit=$code, ✗ lines=$fails"
  if [ "$code" = "0" ] && [ "$fails" -eq 0 ]; then pass "superset seed"; else fail "superset seed"; fi
}

# --- 8a-0: the raw landzone contract (t_0d0162a3) --------------------------
# ci/raw_columns.py is a hand-dumped picture of a schema the INGEST decides at
# run time: grocery_ingest_api._ensure_table creates each raw table from the
# first page the running verisim image serves, and ALTERs in a column when a
# newer image starts serving one. Nothing in a commit keeps the snapshot current,
# so something has to compare it against a LIVE landzone — and the only live
# landzones are on slots.
#
# That is why this comparison lives HERE and not in CI. It used to be a step in
# the static job of .github/workflows/data-lab-ci.yml, with
# `PGURL: host=localhost port=5432 ...`, and a GitHub-hosted runner has nothing
# on 5432: the guard printed `note: EDW unreachable (OperationalError: connection
# refused)` and `--require` turned that into exit 1. The step could never pass,
# so the three steps after it never ran at all (run 46683889389) — a permanently
# red step is not a gate, and it is also not a skip anyone notices. The
# alternative of seeding a postgres service from ci/raw_columns.py would compare
# the snapshot with the fixture built from it, which is the self-consistency
# t_a9e86db0 exists to remove.
#
# So it runs on every cycle — full, --no-wipe and --verify all reach phase 8 —
# against the landzone the slot's own ingest built. That is the comparison the
# drift needs, on the path a source change takes.
#
# Transport: `docker exec -i postgres psql` (--psql-cmd), not libpq. The slot
# host has no psycopg2, no PyYAML and no pip, and this harness holds no role
# password; every other phase reads the EDW exactly this way. `--require` is
# deliberate: without it an unreachable EDW is exit 0, and a skip here is the
# silence this gate exists to remove.
raw_contract_gate() {
  local psql_cmd="docker exec -i postgres psql -U postgres -d grocery"
  local out rc
  echo "  --- raw landzone contract (ci/raw_columns.py vs the live EDW) ---"
  out=$(python3 "$DATALAB/ci/check_raw_columns_fresh.py" \
      --psql-cmd "$psql_cmd" --require 2>&1); rc=$?
  printf '%s\n' "$out" | sed 's/^/  /'
  if [ "$rc" -eq 0 ]; then
    pass "raw landzone contract current (ci/raw_columns.py describes the live EDW)"
  else
    fail "raw landzone contract (guard exit $rc: ci/raw_columns.py does not describe this EDW -- re-dump it, see ci/README.md)"
  fi
}

control_run() {  # control_run <label> <verdict-ERE> <cmd…>
  # One slot-only suite. Three things are read and none of them is a `|| true`:
  #   * the exit code — 0 needed, 2/3 mean "I did not run here" which is NOT a pass;
  #   * the suite's OWN verdict line, echoed into the cycle log, because a suite
  #     that exits 0 without one proved nothing (the t_c35090b5 rule, one level
  #     down);
  #   * the failing lines, so the cycle log says what went red without opening the
  #     suite's own log.
  local label=$1 verdict=$2; shift 2
  local out rc line
  out=$("$@" 2>&1); rc=$?
  printf '%s\n' "$out" > "$LOG_DIR/control-${label%.sh}-$RUN_TAG.log"
  line=$(printf '%s\n' "$out" | grep -E "$verdict" | tail -1)
  case "$rc" in
    3)
      echo "  NOT RUN $label — the suite says it cannot run here (exit 3); that is not a pass"
      printf '%s\n' "$out" | tail -3 | sed 's/^/          /'
      fail "control-$label"
      return ;;
    2)
      echo "  REFUSED $label — the suite refused (exit 2): nothing was certified"
      printf '%s\n' "$out" | grep -E '^REFUSED|^         ' | head -3 | sed 's/^/          /'
      fail "control-$label"
      return ;;
  esac
  if [ "$rc" -ne 0 ]; then
    echo "  RED     $label (exit $rc)"
    [ -n "$line" ] && echo "  $line"
    printf '%s\n' "$out" | grep -E '^(FAIL|  BAD|  BAD |REFUSED|FAIL:)' | head -5 | sed 's/^/          /'
    fail "control-$label"
    return
  fi
  if [ -z "$line" ]; then
    echo "  NO VERDICT $label (exit 0, but its verdict line is missing) — not a pass"
    fail "control-$label"
    return
  fi
  echo "  $line"
  pass "control $label"
}

# 8d helper for test-airflow-csp.py (t_37ce8964, DEF-05). That harness must run
# INSIDE airflow-apiserver — it drives Airflow's own plugin manager and builds
# the real FastAPI app — and it reads its script from stdin (`python - < file`),
# which a control_run command substitution cannot carry. Stage the plugin source
# from THIS tree at the harness's $CSP_PLUGIN default, then pipe the suite in.
# Prints `ALL CHECKS PASSED` on success; a missing container fails the gate.
airflow_csp_control() {
  docker exec airflow-apiserver mkdir -p /tmp/cspcheck &&
  docker cp "$DATALAB/airflow/plugins/csp_middleware.py" \
    airflow-apiserver:/tmp/cspcheck/csp_middleware.py >/dev/null &&
  docker exec -i airflow-apiserver python - \
    < "$DATALAB/e2e-testing/test-airflow-csp.py"
}

# --- 8c: the supported web surfaces (DEF-06, t_15900a17) -------------------
# The sweep used to check five of the ten supported web surfaces (airflow,
# superset, dbt-docs, verisim-api, verisim-ui) and nothing else: homepage,
# cloudbeaver, dockhand, objectstore and marmot could all be down while every
# phase stayed green. The list below is every surface the stack publishes; a
# service added to the stack belongs here (and in the README's services table).
#
# One line per service: "<port>/<path>|<name>|<accept>".
#   tolerant  2xx/3xx/404 — the original five keep the exact semantics they
#             shipped with (the 8c sweep has always accepted 404 on these).
#   strict    2xx/3xx only — a 404 on a health/catalog path is a wrong path (or
#             a broken route), never health. The five new entries are strict.
# Ports are the ones the slot publishes: homepage :80 is csp-homepage (the CSP
# sidecar in front of the loopback :3000 portal), cloudbeaver :8978 is
# csp-cloudbeaver, dockhand is loopback-only at :3000, objectstore's RustFS S3
# API answers /health 200 on :9000, and marmot (its own hash-based CSP, no
# sidecar) answers /health 200 on :8980.
ENDPOINT_TARGETS=(
  "8080/health|airflow|tolerant"
  "8088/|superset|tolerant"
  "8082/|dbt-docs|tolerant"
  "8010/health|verisim-api|tolerant"
  "8501/|verisim-ui|tolerant"
  "80/|homepage|strict"
  "8978/|cloudbeaver|strict"
  "3000/|dockhand|strict"
  "9000/health|objectstore|strict"
  "8980/health|marmot|strict"
)

endpoint_sweep() {  # 8c: service endpoints — GATE, one PASS/FAIL line per surface
  local svc portpath name accept url code bad=0 total
  total=${#ENDPOINT_TARGETS[@]}
  for svc in "${ENDPOINT_TARGETS[@]}"; do
    IFS='|' read -r portpath name accept <<<"$svc"
    url="http://localhost:${portpath}"
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$url")
    case "$code" in
      2*|3*) pass "$name ($code)" ;;
      404)
        if [ "$accept" = tolerant ]; then pass "$name ($code)"
        else fail "$name ($code)"; bad=$((bad + 1)); fi ;;
      *) fail "$name ($code)"; bad=$((bad + 1)) ;;
    esac
  done
  if [ "$bad" -eq 0 ]; then
    pass "supported web surfaces ($total/$total endpoints answered)"
    return 0
  fi
  return 1
}

marmot_catalog_gate() {  # 8c-marmot: live readiness + bootstrap proof (GATE)
  # An open port on :8980 is not the catalog's contract. start.sh runs
  # marmot/bootstrap.py, which exchanges the shipped default admin password for
  # MARMOT_ADMIN_PASSWORD, waits for the plugin loader, and creates the three
  # ingestion schedules (edw-postgres, dbt-grocery, airflow-dags). Prove that
  # work is visible through the API, read-only: health -> admin login -> plugin
  # set -> schedules. The credential is the slot's own, read from global.env
  # (never the tracked sentinel, never argv).
  local port base tmp pw body code status tok plugins names need miss s
  port="${MARMOT_PORT:-}"
  if [ -z "$port" ]; then
    port=$(sed -n 's|^MARMOT_PORT=||p' "$DATALAB/marmot/.env" 2>/dev/null | head -1 | sed 's/[[:space:]]*#.*$//')
  fi
  port="${port:-8980}"
  base="http://localhost:$port"
  tmp="$LOG_DIR/marmot-catalog-probe.json"
  pw=$(sed -n 's|^MARMOT_ADMIN_PASSWORD=||p' "$DATALAB/global.env" 2>/dev/null | head -1 | sed 's/[[:space:]]*#.*$//')
  if [ -z "$pw" ]; then
    fail "marmot catalog (no MARMOT_ADMIN_PASSWORD in $DATALAB/global.env — bootstrap unproven)"
    return 1
  fi

  # 1. readiness: /health 200 and status healthy
  code=$(curl -sS -o "$tmp" -w "%{http_code}" --max-time 10 "$base/health" 2>/dev/null)
  status=$(python3 -c 'import json,sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    raise SystemExit
print(d.get("status", ""))
' "$tmp" 2>/dev/null)
  if [ "$code" != 200 ] || [ "$status" != healthy ]; then
    fail "marmot catalog readiness (/health $code, status=${status:-unreadable})"
    return 1
  fi

  # 2. bootstrap step 1: the admin password was exchanged off the shipped default
  body=$(MARMOT_PROBE_PW="$pw" python3 -c 'import json,os; print(json.dumps({"username":"admin","password":os.environ["MARMOT_PROBE_PW"]}))')
  code=$(printf '%s' "$body" | curl -sS -o "$tmp" -w "%{http_code}" --max-time 10 \
      -H 'Content-Type: application/json' --data-binary @- \
      "$base/api/v1/users/login" 2>/dev/null)
  tok=$(python3 -c 'import json,sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    raise SystemExit
print("" if d.get("requires_password_change") else d.get("access_token", ""))
' "$tmp" 2>/dev/null)
  if [ "$code" != 200 ] || [ -z "$tok" ]; then
    fail "marmot catalog bootstrap (admin login HTTP $code — password exchange or MARMOT_ADMIN_PASSWORD drift)"
    return 1
  fi

  # 3. the plugin loader finished and the three required plugins are present
  code=$(curl -sS -o "$tmp" -w "%{http_code}" --max-time 10 \
      -H "Authorization: Bearer $tok" "$base/api/v1/plugins" 2>/dev/null)
  plugins=$(python3 -c 'import json,sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    print("unreadable"); raise SystemExit
if d.get("loading"):
    print("loading"); raise SystemExit
ids = {p.get("id") for p in (d.get("plugins") or []) if isinstance(p, dict)}
miss = sorted({"postgresql", "dbt", "airflow"} - ids)
print("ready" if not miss else "missing:" + ",".join(miss))
' "$tmp" 2>/dev/null)
  if [ "$code" != 200 ] || [ "$plugins" != ready ]; then
    fail "marmot catalog plugin loader (HTTP $code, $plugins)"
    return 1
  fi

  # 4. bootstrap step 3: the ingestion schedules exist. dbt-grocery is skipped
  #    by bootstrap.py until airflow/dbt/grocery/target/manifest.json exists (a
  #    first dbt run creates it), so it is required only when that manifest is
  #    on this host; edw-postgres and airflow-dags are unconditional.
  code=$(curl -sS -o "$tmp" -w "%{http_code}" --max-time 10 \
      -H "Authorization: Bearer $tok" "$base/api/v1/ingestion/schedules" 2>/dev/null)
  names=$(python3 -c 'import json,sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    raise SystemExit
print(" ".join(sorted(s.get("name", "") for s in (d.get("schedules") or []) if isinstance(s, dict))))
' "$tmp" 2>/dev/null)
  need="edw-postgres airflow-dags"
  if [ -f "$DATALAB/airflow/dbt/grocery/target/manifest.json" ]; then
    need="$need dbt-grocery"
  fi
  miss=""
  for s in $need; do
    case " $names " in *" $s "*) ;; *) miss="$miss $s" ;; esac
  done
  if [ "$code" != 200 ] || [ -n "$miss" ]; then
    fail "marmot catalog schedules (HTTP $code, missing:${miss:-none} present:${names:-none})"
    return 1
  fi
  pass "marmot catalog ready (health, admin login, plugins loaded, schedules: $names)"
  return 0
}

phase_verify() {
  echo "=== Phase 8: VERIFY ==="
  # 8-pre: never emit a data verdict for a platform that is still moving, or one
  # that is inside the raw-layer recovery window (raw dropped, not rebuilt yet).
  if ! verify_at_rest; then
    # A refusal stands in for a verdict that was NOT produced. If a phase above
    # already failed, exit 3 would hide that failure behind "cannot verify" — the
    # run keeps its FAIL and the verify phase reports no data verdict at all.
    if [ -n "$FAILED" ]; then
      echo "  NOTE: a phase above already failed, so this run reports FAIL; no data"
      echo "        verdict was produced for the verify phase (see REFUSED above)."
      return
    fi
    echo
    echo "OVERALL: CANNOT VERIFY — ${VERIFY_REFUSAL:-no data verdict possible} (exit $EXIT_CANNOT_VERIFY)"
    exit "$EXIT_CANNOT_VERIFY"
  fi
  # 8a-0: the raw landzone contract. A structural reading of the landzone the
  # ingest built, and the one comparison that can see a snapshot going stale
  # (t_a9e86db0 / t_0d0162a3). It runs FIRST among the structural checks because
  # everything below reads the same schemas: a staging layer built against a
  # snapshot that no longer describes this EDW is a green run describing the
  # wrong warehouse.
  raw_contract_gate

  # 8a: structural checks (DB-level; see verify_seed.sh for the queries)
  bash "$DATALAB/superset/verify_seed.sh" > "$LOG_DIR/verify_seed.out" 2>&1 || fail "verify_seed.sh"
  grep -E "per-dashboard: 9 = [0-9]+" "$LOG_DIR/verify_seed.out" | tail -1
  local n_dashes n_null_ds n_null_qc
  n_dashes=$(docker exec postgres psql -U postgres -d superset -tAc "select count(*) from dashboards")
  n_null_ds=$(docker exec postgres psql -U postgres -d superset -tAc "select count(*) from slices where datasource_id is null")
  n_null_qc=$(docker exec postgres psql -U postgres -d superset -tAc "select count(*) from slices where query_context is null")
  [ "$n_dashes" -ge 11 ] && pass "11+ dashboards ($n_dashes)" || fail "dashboards ($n_dashes)"
  [ "$n_null_ds" -eq 0 ] && pass "datasource_id all set" || fail "$n_null_ds charts missing datasource_id"
  [ "$n_null_qc" -eq 0 ] && pass "query_context all set" || fail "$n_null_qc charts missing query_context"

  # 8a-i: reporting/registry.yml is the only artifact stating what each dashboard
  # must show, and the counts above cannot see a divergence from it: a domain can
  # append a mart, never chart it, and every count stays green. verify_seed.sh
  # step [5] already ran the gate and folded it into that script's exit status;
  # this reports it as its own phase so the reason a run is red is visible.
  if grep -q "^registry coverage: OK$" "$LOG_DIR/verify_seed.out"; then
    local reg_pairs
    reg_pairs=$(docker exec superset python3 /app/superset_home/verify_registry_coverage.py \
                  --registry-only 2>/dev/null | grep -o 'pairs: [0-9]*' | head -1)
    pass "registry<->dashboard coverage ($reg_pairs)"
  else
    fail "registry<->dashboard coverage — see verify_seed.out step [5]"
    grep -A8 "registry<->dashboard coverage" "$LOG_DIR/verify_seed.out" \
      | grep -E "✗|declared by|DO NOT EXIST" | head -6 | sed 's/^/        /'
  fi

  # 8a-ii: every mart dataset must carry the schema the EDW has NOW. A dataset's
  # column list is a snapshot taken at registration and the marts are CTAS-built on
  # every dbt run, so a mart that gained or renamed a column leaves its dataset
  # stale — the chart then 400s in the browser while the data API, the two checks
  # above and this gate's own exit code all stay green. Only the DOM scan saw it
  # before, and it only sees the tiles a human happens to load.
  local md_out md_rc
  md_out="$(bash "$DATALAB/superset/verify_dataset_metadata.sh" 2>&1)"; md_rc=$?
  printf '%s\n' "$md_out" >> "$LOG_DIR/verify_seed.out"
  printf '%s\n' "  --- dataset metadata vs the EDW ---"
  printf '%s\n' "$md_out" | grep -E "^(EDW mart tables|  ✗|      |  note:|STALE|OK:|SKIP:)" | sed 's/^/  /'
  [ "$md_rc" -eq 0 ] && pass "dataset metadata matches the EDW" \
    || fail "dataset metadata stale (gate exit $md_rc)"

  # 8a-iii: the dbt documentation floor. An undocumented model is not a broken
  # model — `dbt parse`, the DAG and the mart gate all stay green on a project
  # where every mart has no description and no grain, which is exactly the
  # state this stack shipped in (8 of 86 described, 0 grains, 0 exposures as of
  # t_88d6a5cd). The dbt-docs catalog on :8082 rendered a bare column dump with
  # lineage that stopped at the mart layer and nothing said so. This gate reads
  # target/manifest.json and requires a description, a grain and a described
  # column per model, plus exposures that agree with reporting/registry.yml.
  local dg_out dg_rc
  dg_out="$(bash "$DATALAB/superset/verify_docs.sh" --project "$DATALAB/airflow/dbt/grocery" 2>&1)"; dg_rc=$?
  printf '%s\n' "$dg_out" >> "$LOG_DIR/verify_seed.out"
  printf '%s\n' "  --- dbt documentation floor ---"
  printf '%s\n' "$dg_out" | grep -E "^(models:|exposures:|OK:|DOCS GATE|  [a-z].*\()" | sed 's/^/  /'
  [ "$dg_rc" -eq 0 ] && pass "dbt models documented (descriptions, grains, exposures)" \
    || fail "dbt documentation floor not met (gate exit $dg_rc)"

  # 8a-iv: every raw_relation_exists()-guarded staging model must have built the arm
  # its slot actually supports. A guarded model's REAL arm is only compiled where the
  # raw landzone holds the relation, so on any other slot that arm is never exercised
  # — and a broken real arm is a DATABASE Error, which `dbt parse` and `dbt compile`
  # both accept, so no static check sees it. `run_staging` is ONE dbt invocation, so
  # one bad arm takes staging and every mart built on it down (t_e242247b: four broken
  # arms, staging 37/41, mart=0, seeder exiting 1).
  #
  # `--no-build`: the pipeline phase already ran dbt, and the probe reads
  # target/run/. The verdict that matters is
  #   "relation exists but the DEGRADED branch compiled"
  # which is reported while `dbt run` stays GREEN — the model silently publishes an
  # empty set over a table that has rows. That is the state this gate exists for; the
  # "did not build" verdict is only an earlier-stated version of a failure the run
  # already has.
  local gp_out gp_rc
  gp_out="$(python3 "$DATALAB/airflow/dbt/grocery/tools/probe_guarded_real_branches.py" \
      --project "$DATALAB/airflow/dbt/grocery" \
      --dbt-project-dir /opt/airflow/dbt/grocery \
      --profiles-dir /opt/airflow/dbt --no-build 2>&1)"; gp_rc=$?
  printf '%s\n' "$gp_out" >> "$LOG_DIR/verify_seed.out"
  printf '%s\n' "  --- guarded staging branches ---"
  printf '%s\n' "$gp_out" | grep -E "^stg_|^FAIL|^all " | sed 's/^/  /'
  [ "$gp_rc" -eq 0 ] && pass "guarded staging models built the arm their slot supports" \
    || fail "a guarded staging model built the wrong arm (probe exit $gp_rc)"

  # 8a-v: the DAG bundle must hold only files the repo tracks, and the DagBag must
  # attribute each dag_id to the file that DECLARES it. CT107 held an untracked,
  # four-week-old copy of grocery_ingest_api.py under dags/_t_b332c9f7/ that declared
  # the same dag_id; a fix deployed to the tracked file, the worker filled its DagBag
  # from the stale copy (`Filling up the DagBag from /opt/airflow/dags/_t_b332c9f7/…`),
  # the run executed old code and reported success. Nothing else in this script can
  # see that: the copy is untracked, it lives under the DAG mount, and Airflow raises
  # no error for a duplicate dag_id — whichever file it parses last owns the id.
  # The second shape is the same blindness: a parsed test script that loads a DAG
  # module by path ADOPTS that DAG (dag.fileloc said tests/test_schema_drift.py for
  # grocery_ingest_api), so the parse path in every log line names the wrong file.
  # A green pipeline running old code is indistinguishable from a green pipeline
  # running the fix — which is what this whole script exists to tell apart. Exit 3
  # from the check means it could not read the live DagBag: that certifies nothing,
  # so it fails the cycle rather than passing it.
  local dr_out dr_rc
  dr_out="$(python3 "$DATALAB/airflow/dags/tools/check_dag_registry.py" \
      --dags-dir "$DATALAB/airflow/dags" --airflow 2>&1)"; dr_rc=$?
  printf '%s\n' "$dr_out" >> "$LOG_DIR/verify_seed.out"
  printf '%s\n' "  --- DAG bundle: tracked files only, attributed to their declarer ---"
  printf '%s\n' "$dr_out" | grep -E "^(dags dir|repo |tracked \.py|untracked \.py|declared dag_ids|defects|FAIL|NOTE)|^  LIVE" | sed 's/^/  /'
  [ "$dr_rc" -eq 0 ] && pass "DAG bundle clean (no shadow DAG file, attribution matches the declarer)" \
    || fail "a file the repo does not track can win the DAG parse (check exit $dr_rc)"

  # 8a-vi: every dbt count the docs quote must match the project. The one-liners
  # in AGENTS.md, airflow/README.md and the dbt project's own AGENTS.md are
  # snapshots; nothing re-derived them, and nothing ran the guard that does (the
  # only hits for test_manifest_vs_docs were the guard itself and a docstring in
  # ci/). Measured consequence: eight tests/*.sql landed between cb4ac3b and
  # dc813bf while three of four doc one-liners stayed at 40, and no phase saw it —
  # every other gate reads the tree or the DB, and the docs are neither. The truth
  # here is the slot's target/manifest.json (written by the pipeline phase, and the
  # authority for which nodes dbt will actually build); --dbt-parse is deliberately
  # NOT passed, because re-parsing costs minutes and would check a manifest this
  # run did not build.
  #
  # Run from the CHECKOUT, never containerised: the guard locates the docs by
  # walking up from its own __file__, so at /opt/airflow/dags/tests/ inside
  # airflow-worker the repo is unreachable, it prints `SKIP no doc claims checked`
  # and returns 0 — a green line that verified nothing. The `SKIP` is the guard
  # being honest about a container path, not the check.
  local mc_out mc_rc
  mc_out="$(python3 "$DATALAB/airflow/dags/tests/test_manifest_vs_docs.py" \
      --project "$DATALAB/airflow/dbt/grocery" 2>&1)"; mc_rc=$?
  printf '%s\n' "$mc_out" >> "$LOG_DIR/verify_seed.out"
  printf '%s\n' "  --- dbt docs counts vs the tree ---"
  printf '%s\n' "$mc_out" | grep -E "^(truth from|PASS |FAIL |[0-9]+ passed|failed:|dbt package contract UNRUNNABLE)" | sed 's/^/  /'
  [ "$mc_rc" -eq 0 ] && pass "dbt docs counts match the tree" \
    || fail "dbt docs/package-contract gate failed (exit $mc_rc) — read its output: a doc count, the package contract, or git itself"

  # 8a-vii: the dags/tests battery (t_9f0a2072). Until this phase, three suites ran
  # here by hand — test_source_window_contract.py, test_retention_registry.py,
  # test_profile_env_var.py — and the other 31 in the battery had NO caller: CI
  # blocked on the static 11, `run_all.py` classified the rest, and "the 18 worker
  # suites" was a command in a README. A runner nothing runs is a documented ritual,
  # not a guard (t_bddc7add, one level up).
  #
  # WHY THE STATIC TIER RUNS HERE AND NOT ONLY THE WORKER ONE. Two of the three
  # hand-run suites live in `static`, and they are exactly the pair CI cannot assert:
  # test_source_window_contract.py's published-contract section SKIPS without a source
  # DB, and a hosted runner has none. Dropping them because "the battery covers them"
  # would take the only live-source assertion of the generator contract out of every
  # gate — the defect this card exists to end, one tier over. So the phase runs
  # `--tier static --tier worker` and keeps REQUIRE_SOURCE_CONTRACT=1 (t_9a33735e): a
  # source whose generator predates `control.generator_contract` is a real finding —
  # the source delete refuses on it — so it fails by name here instead of skipping.
  # The two suites the harness already covers elsewhere are skipped BY NAME, and the
  # `--skip` shows as SKIP with its reason rather than running twice with different
  # arguments: 8a-vi above runs test_manifest_vs_docs.py from the CHECKOUT (inside the
  # worker it walks up from /opt/airflow/dags/tests, finds no repo, prints `SKIP no
  # doc claims checked` and exits 0 — a green line that verified nothing), and
  # test_semantic_serve_spec.py has its own CI step with a flag this battery does not
  # pass. `run_all.py` also skips both here BY ITSELF when the repo tree is not above
  # itself (t_4e9ae68c: it used to run them and print a permanent FAIL plus that
  # vacuous green); the explicit `--skip` is kept because it makes the intent local
  # and pins the reason line this phase has always printed. `run_all.py` is also the
  # registry parity check: a suite on disk that nobody classified, or an entry whose
  # file is gone, reddens this phase.
  #
  # THE TOTAL LINE IS THE PHASE'S EVIDENCE (t_c35090b5). run_all.py prints
  # `TOTAL: N passed, M failed, K skipped`; the grep below quotes it plus every
  # FAIL/SKIP row into the phase log, and the full output goes to verify_seed.out. A
  # missing TOTAL is a FAILURE, not a quiet pass — the verdict has to be quotable.
  local bat_out bat_rc bat_total
  bat_out="$(docker exec -e PYTHONPATH=/opt/airflow/dags -e REQUIRE_SOURCE_CONTRACT=1 \
      airflow-worker python /opt/airflow/dags/tests/run_all.py \
      --tier static --tier worker \
      --skip test_manifest_vs_docs.py --skip test_semantic_serve_spec.py 2>&1)"; bat_rc=$?
  printf '%s\n' "$bat_out" >> "$LOG_DIR/verify_seed.out"
  bat_total=$(printf '%s\n' "$bat_out" | sed -n 's/^TOTAL: //p' | tail -1)
  printf '%s\n' "  --- dags/tests battery: static + worker tiers (run_all.py) ---"
  printf '%s\n' "$bat_out" | grep -E "^(TOTAL:|FAILED |UNCLASSIFIED|REGISTRY|  (FAIL|SKIP))" | sed 's/^/  /'
  if [ -z "$bat_total" ]; then
    fail "dags/tests battery printed no TOTAL line (run_all.py exit $bat_rc) — no verdict was produced"
  elif [ "$bat_rc" -eq 0 ]; then
    pass "dags/tests battery green (static + worker: $bat_total)"
  else
    fail "dags/tests battery red (run_all.py exit $bat_rc: $bat_total — see verify_seed.out)"
  fi

  # 8b: data actually flowed through (raw loaded, mart layer populated).
  # The numbers come from measure_edw, taken before the guard decided the
  # platform was at rest — raw_* is loaded by ingest COPY/INSERT, which IS
  # counted by n_live_tup; marts are CTAS-built and need the row probe.
  # A layer that is empty here has already been cleared by the guard above
  # (last load succeeded), so these are data findings, not a rebuild window.
  [ "$RAW_ROWS" -gt "$RAW_ROWS_MIN" ] && pass "raw populated ($RAW_ROWS rows)" || fail "raw empty-ish ($RAW_ROWS)"
  mart_gate

  # 8b-ii: the EDW must not hold MORE rows than the source it was loaded from,
  # over the window BOTH layers still hold.
  # A row-count floor is not a data-correctness check: on 2026-09-21 the ingest
  # was reading the *previous* host's Verisim through a stale IP and loaded
  # 1,136,360 foreign transactions against a 98,112-row source, and every check
  # above still passed (t_05b48b69). The full per-table invariant runs in the
  # ingest DAG (verify_raw_vs_source); these are the load-bearing tables.
  #
  # WHY A WINDOW AND NOT WHOLE TABLES (t_010b12d5). Both halves of
  # `grocery_retention` have run by the time this phase reports — phase 6 drains
  # the catch-up run — and the policy deliberately keeps the EDW ONE DAY WIDER
  # than the source (32 vs 31: the ingest can re-read anything the source still
  # holds, so a tighter EDW window re-creates a child whose parent is gone).
  # After a trim, total counts therefore differ by construction on a perfectly
  # healthy slot, and this gate failed every cycle that ran retention after the
  # seed came back deeper than the policy. Comparing inside the source's own
  # retention window keeps the invariant that matters ("the EDW never holds a row
  # the source does not, within the span both are required to keep") and the
  # excess it exists for — foreign rows, dated in the recent window — is inside
  # that span. `employees` is a dimension, never trimmed, so it stays a total.
  local src_window cut
  src_window=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select val from variable where key = 'grocery_retention_source_days'" 2>/dev/null | tr -d ' \r')
  case "$src_window" in ''|*[!0-9]*) src_window=31 ;; esac
  cut="now() - make_interval(days => $src_window)"
  echo "  parity window: the ${src_window}d the source half keeps (the EDW keeps one day more by policy)"
  # The raw layer's dates are TEXT (dlt lands the API's JSON as text and the ingest
  # does not retype it), so a bare comparison against `now()` is
  # `operator does not exist: text >= timestamp with time zone` — measured on the
  # first draft of this check. The cast is behind the same regex guard the retention
  # tool uses (`date_expr`): a row whose text is not a date casts to NULL and is not
  # counted, rather than failing the whole gate on one bad value. The SOURCE side is
  # real timestamptz/date, where that guard would itself be an error.
  text_ge() {  # text_ge <column> -> a guarded "column >= the cutoff" predicate
    printf "(case when %s ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}' then (%s)::timestamptz end) >= %s" \
      "$1" "$1" "$cut"
  }
  check_no_excess() {  # <raw rel> <source rel> [<raw date col> [<source predicate>]]
    local r s where_r="true" where_s="true"
    [ -n "${3:-}" ] && where_r="$(text_ge "$3")"
    [ -n "${4:-}" ] && where_s="$4"
    [ -n "${3:-}" ] && [ -z "${4:-}" ] && where_s="$3 >= $cut"
    r=$(docker exec postgres psql -U postgres -d grocery -tAc "select count(*) from $1 where $where_r" 2>/dev/null | tr -d ' ')
    s=$(docker exec verisim-grocery psql -U verisim -d grocery -tAc "select count(*) from $2 where $where_s" 2>/dev/null | tr -d ' ')
    if [ -z "$r" ] || [ -z "$s" ]; then fail "parity $1 vs $2 (unreadable)"; return; fi
    echo "  parity $1=$r <= $2=$s"
    if [ "$r" -gt "$s" ]; then
      fail "parity $1 vs $2 ($r raw > $s source)"
    else
      pass "parity $2 ($r of $s rows)"
    fi
  }
  check_no_excess raw_pos.transactions pos.transactions transaction_dt
  check_no_excess raw_pos.transaction_items pos.transaction_items transaction_dt \
      "transaction_id in (select transaction_id from pos.transactions where transaction_dt >= $cut)"
  check_no_excess raw_timeclock.events timeclock.events event_dt
  check_no_excess raw_hr.employees hr.employees

  # 8b-iii: field-level column profile — REPORT ONLY (t_0845f224).
  # 785 dbt tests assert keys, references and accepted values; none of them can see
  # a column that is entirely NULL, entirely zero, frozen on one value, negative on
  # a quantity, or dated in the future. data-tests/column_profile.py can — it found
  # 197 such columns across 2,200 on this slot — and until now NOTHING ran it, which
  # is exactly how that state went unnoticed for weeks.
  #
  # Report-only ON PURPOSE: the findings it reports are still open (a verisim/dbt
  # fix per class), and a gate that is permanently red is a gate nobody reads. So
  # this phase logs one summary line and the JSON, and never calls fail(). When the
  # known findings are cleared and rules.json holds only by-design entries, this
  # becomes the hard gate — flip it deliberately, not by accident.
  #
  # It runs on THIS host: full-cycle.sh is executed on the slot, so the harness is
  # pointed at the local postgres container via --psql-cmd instead of ssh'ing to
  # itself. A harness failure (exit 3: SQL error, no rows) is reported as NO
  # PROFILE rather than as a clean profile — a partial profile that looks green is
  # the defect class this suite was built after (jsonb_build_object's 100-argument
  # cap errored on a 67-column mart while psql exited 0).
  local cp_json cp_out cp_rc cp_rels cp_find cp_rules
  cp_json="$LOG_DIR/column-profile-$RUN_TAG.json"
  cp_out="$(python3 "$DATALAB/data-tests/column_profile.py" \
      --host "$IP" \
      --psql-cmd "docker exec -i postgres psql -U postgres -d grocery" \
      --json "$cp_json" 2>&1)"; cp_rc=$?
  printf '%s\n' "$cp_out" >> "$LOG_DIR/verify_seed.out"
  cp_rels=$(printf '%s\n' "$cp_out" | sed -n 's/^profiled \([0-9]*\) relations \/ \([0-9]*\) columns.*/\1 relations \/ \2 columns/p' | head -1)
  cp_find=$(printf '%s\n' "$cp_out" | sed -n 's/^findings: //p' | head -1)
  cp_rules=$(printf '%s\n' "$cp_out" | sed -n 's/^## \([a-z_]*\).*(\([0-9]*\)).*/\1=\2/p' | paste -sd, -)
  echo "  --- field-level column profile (report-only) ---"
  if [ -s "$cp_json" ] && [ -n "$cp_rels" ]; then
    echo "  column-profile: ${cp_rels} / ${cp_find:-?} findings (${cp_rules:-none}) rc=$cp_rc json=$cp_json"
  else
    echo "  column-profile: NO PROFILE (harness rc=$cp_rc) — no field-level verdict was produced,"
    echo "                  and this is not a pass: $cp_json is empty or missing."
    printf '%s\n' "$cp_out" | tail -3 | sed 's/^/                  /'
  fi

  # 8b-iv: the battery's LIVE tier (t_9f0a2072). Five suites that need the platform
  # the phases above just built, which is why this sits here and not next to 8a-vii's
  # static checks: test_incremental_watermarks.py reads the union of both source clocks
  # out of the source API AND the source DB, test_verify_raw_vs_source.py's last three
  # cases are end-to-end against that live source, test_ingest_serialization.py takes
  # advisory locks on the real EDW, test_retention_guard_live.py writes and deletes
  # rows in a scratch schema, and test_metadata_version_retention.py needs the Airflow
  # metadata DB. On a virgin slot the tier is unrunnable by construction — raw and the
  # source have to be populated first.
  #
  # THEY ARE NOT READ-ONLY, and that is checked rather than assumed: the retention
  # suite creates `retention_selftest`-family scratch schemas and drops them in a
  # `finally`, the serialization suite's locks are released with its connections, and
  # the metadata case is a DRY RUN that asserts the row count is unchanged (its case
  # 9d). Measured on CT106 2026-12-07: TOTAL: 5 passed, 0 failed, 411 checks, ~25 s.
  #
  # Kept as its own phase, not folded into 8a-vii, so a red here reads as "the data
  # layer's live half" and not as "a unit suite broke". If this tier is ever taken out
  # of the cycle, say so HERE and in airflow/README.md — an unrun tier must never read
  # as a passing one.
  local liv_out liv_rc liv_total
  liv_out="$(docker exec -e PYTHONPATH=/opt/airflow/dags \
      airflow-worker python /opt/airflow/dags/tests/run_all.py --tier live 2>&1)"; liv_rc=$?
  printf '%s\n' "$liv_out" >> "$LOG_DIR/verify_seed.out"
  liv_total=$(printf '%s\n' "$liv_out" | sed -n 's/^TOTAL: //p' | tail -1)
  printf '%s\n' "  --- dags/tests battery: live tier (run_all.py) ---"
  printf '%s\n' "$liv_out" | grep -E "^(TOTAL:|FAILED |UNCLASSIFIED|REGISTRY|  (FAIL|SKIP))" | sed 's/^/  /'
  if [ -z "$liv_total" ]; then
    fail "dags/tests live tier printed no TOTAL line (run_all.py exit $liv_rc) — no verdict was produced"
  elif [ "$liv_rc" -eq 0 ]; then
    pass "dags/tests live tier green ($liv_total)"
  else
    fail "dags/tests live tier red (run_all.py exit $liv_rc: $liv_total — see verify_seed.out)"
  fi

  # 8c: service endpoints — every supported web surface, one PASS/FAIL line
  # each, then the Marmot catalog readiness/bootstrap gate (DEF-06,
  # t_15900a17). Both are GATES: a dead port, a wrong path on the strict
  # entries, a catalog still on the shipped default password, an unfinished
  # plugin load or a
  # missing ingestion schedule all append a FAIL to FAILED.
  endpoint_sweep
  marmot_catalog_gate
  # The final gate is scripted now (t_48a6bfb2): e2e-testing/dom-scan.js renders
  # every dashboard in headless Chromium and reads the DOM the user sees, because
  # an API 200 is not proof that a chart renders (39 broken tiles once passed every
  # API and DB gate). It runs from a WORKSTATION with node >= 22 + Chromium — this
  # slot has neither — so the command is printed here rather than run, and exit 2/3
  # must never be read as a pass.
  echo "  NOTE: browser DOM verification of every dashboard is the FINAL gate;"
  echo "        it is scripted (e2e-testing/dom-scan.js) and runs from a"
  echo "        workstation that has node >= 22 + Chromium:"
  echo "            bash e2e-testing/dom-scan.sh $IP"
  echo "        exit 0 clean | 1 error tiles | 2 wrong page | 3 harness failure;"
  echo "        2 and 3 certify NOTHING. See e2e-testing/README.md, skill e2e-testing."

  # --- 8d: the slot-only control battery (t_bfa91143; + CSP checks t_37ce8964)
  # Nine e2e-testing suites — the seven `test-*.sh` control suites plus the two
  # CSP Python checks (`test-csp-proxy.py`, `test-airflow-csp.py`) — are green
  # ON A SLOT and cannot run on a hosted runner: they burst HTTP at a live
  # Superset, `docker cp` into the deployed worker, run dbt against the real
  # landzone, build a throwaway cluster, or need the slot's
  # `_conf/superset/pip-extra`, the sidecars, or the live airflow-apiserver.
  # The CI static job wires the offline half of the suite (t_f8f7056d); this is
  # the slot-side half. Until this phase existed NONE of them had an automated
  # caller — `full-cycle.sh` named them only in prose — and a suite nothing runs
  # rots while reading as coverage.
  #
  # Placement is deliberate:
  #   * inside phase 8, so --verify reaches them: the gate must be reachable in
  #     every mode, or a verify-only PASS claims less than it appears to;
  #   * after 8c, because all nine need the services up and the endpoint sweep
  #     above is what proves they are;
  #   * no earlier than phase 4, because test-superset-csrf.sh needs the
  #     `_conf/superset/pip-extra` that phase 3/4 writes.
  #
  # EVERY ONE IS A GATE. None is report-only: the report-only caller in this
  # harness is 8b-iii's field-level column profile (its FINDINGS are open and
  # must not fail a cycle), while test-column-profile.sh proves the profiler's
  # rules still FIRE — a property of the tool, which has to go red when it
  # breaks or 8b-iii's "N findings" line is a green line that verified nothing.
  # control_run() therefore reads the exit code AND the suite's own verdict line;
  # exit 2/3 ("I did not run here") fails the phase, because on a slot the
  # prerequisite exists and a gate that did not run is not a pass.
  if [ "${CONTROL_BATTERY:-1}" != 1 ]; then
    echo "  NOTE: slot-only control battery DISABLED (CONTROL_BATTERY=$CONTROL_BATTERY)."
    echo "        The nine e2e-testing suites did NOT run here, so their verdicts are"
    echo "        absent from this log. That is not a pass — it exists for the offline"
    echo "        control-flow test (test-full-cycle-guard.sh), never for a slot run."
  else
    local sc_user sc_pw sc_image
    # The Superset admin credential is generated per host (t_8bfb10c8) and is
    # declared in global.env; read it from there rather than leaning on the
    # pre-rotation default, which a fresh reseed has already replaced.
    sc_pw=$(sed -n 's|^SUPERSET_ADMIN_PASSWORD=||p' "$DATALAB/global.env" 2>/dev/null | head -1 | sed 's/[[:space:]]*#.*$//')
    sc_user=$(sed -n 's|^SUPERSET_ADMIN_USERNAME=||p' "$DATALAB/global.env" 2>/dev/null | head -1 | sed 's/[[:space:]]*#.*$//')
    sc_user="${sc_user:-admin}"
    # Prove the CSRF suite against the image this slot actually runs, not a tag
    # baked into the suite: a pinned-elsewhere image would test someone else's
    # Superset. The suite's own default is the fallback.
    sc_image=$(docker inspect superset --format '{{.Config.Image}}' 2>/dev/null)
    sc_image="${sc_image:-apache/superset:4.1.2}"
    [ -n "$sc_pw" ] || echo "  NOTE: no SUPERSET_ADMIN_PASSWORD in $DATALAB/global.env —" \
                          "test-rate-limits.sh falls back to the pre-rotation default"
    echo "  --- slot-only control battery: nine suites, every one a GATE ---"
    control_run "column-profile.sh" '^COLUMN PROFILE TESTS: (PASS|FAIL)' \
      bash "$DATALAB/e2e-testing/test-column-profile.sh"
    control_run "mart-probe.sh" '^MART PROBE TESTS: (PASS|FAIL)' \
      bash "$DATALAB/e2e-testing/test-mart-probe.sh" "$DATALAB/e2e-testing/full-cycle.sh"
    control_run "freshness-history-guard.sh" '^NEGATIVE CONTROL: [0-9]+ passed, [0-9]+ failed' \
      bash "$DATALAB/e2e-testing/test-freshness-history-guard.sh"
    control_run "staging-view-swap.sh" '^STAGING VIEW SWAP: (PASS|FAIL)' \
      bash "$DATALAB/e2e-testing/test-staging-view-swap.sh"
    control_run "loyalty-cohort-fanout.sh" '^LOYALTY FAN-OUT: (PASS|FAIL)' \
      bash "$DATALAB/e2e-testing/test-loyalty-cohort-fanout.sh"
    # CSP (t_37ce8964, DEF-05): the sidecar check compares every public port with
    # its loopback upstream (read-only, on this host); the airflow check stages
    # the tree's plugin into airflow-apiserver and runs there through Airflow's
    # own plugin manager (airflow_csp_control, above).
    control_run "test-csp-proxy.py" '^ALL CHECKS PASSED$' \
      python3 "$DATALAB/e2e-testing/test-csp-proxy.py"
    control_run "test-airflow-csp.py" '^ALL CHECKS PASSED$' \
      airflow_csp_control
    control_run "superset-csrf.sh" '^  (PASS|FAIL): ' \
      env PIP_EXTRA="$DATALAB/_conf/superset/pip-extra" SUPERSET_IMAGE="$sc_image" \
      bash "$DATALAB/e2e-testing/test-superset-csrf.sh"
    # LAST on purpose: it deliberately exhausts the Superset login budget for this
    # host's source address, so anything after it that needs a fresh login would
    # measure the burst's own leftovers.
    control_run "rate-limits.sh" '^RESULT: (PASS|FAIL)' \
      env SUPERSET_USER="$sc_user" SUPERSET_PASS="$sc_pw" \
      bash "$DATALAB/e2e-testing/test-rate-limits.sh" "$IP"
  fi
}

# --- phase 9: arm the slot's full DAG set ----------------------------------
# Phase 6 arms the six DAGs the PIPELINE needs. The rest of ARMED_DAGS is armed
# HERE, after phases 6-8 have built the data and seeded Superset: the four
# SCHEDULED ones (grocery_freshness, airflow_metadata_maintenance,
# exec_report_s3_export, support_complete_pipeline) so their scheduler catch-up
# runs land on a populated slot instead of dying at birth against empty marts or
# an unseeded Superset (the class t_010b12d5 fixed for grocery_retention; see the
# ARMED_DAGS comment above), and the two `schedule=None` support children, which
# are ARM-ONLY: arm them, mint nothing, wait for nothing. The support umbrella's
# catch-up run IS waited on and its outcome asserted — it is the cycle's proof
# that a freshly provisioned slot runs the support chain by itself (t_f0d87e47).
#
# Why this phase exists at all (t_dee9a636): `install.sh` leaves every DAG paused
# and a wiped metadata db recreates them paused, so a cycle that armed six of
# nine handed back a slot that `deploy.sh <vmid> --inspect` calls
# `provisioned=no` — the exact symptom of t_e8bf6977, on a slot that had just
# passed a full e2e cycle. The arm is a property of the SLOT, not a data verdict,
# so it is measured against the metadata db directly (the same read infra's
# step 8 does): the unpause command exits 0 even for a dag_id the instance does
# not have, so its exit code is not evidence — the read-back is.
ARM_MAX_MIN="${ARM_MAX_MIN:-30}"      # give up waiting for the catch-up runs
ARM_POLL_S="${ARM_POLL_S:-10}"        # poll interval, seconds
ARM_GRACE_S="${ARM_GRACE_S:-60}"      # how long to wait for a run to be minted
# The ARM_ONLY names with NO schedule: unpausing one mints no run, so phase 9 arms
# it and never waits for a catch-up run. It is a separate list rather than a
# subtraction phase 9 does not need, because the fact has a record — `schedule=None`
# in the DAG source — and `e2e-testing/test-armed-dags.sh` checks this list against
# exactly that (`airflow/dags/support_ingest_api.py`, `…/support_dbt.py`), both
# directions, so a DAG that gains or loses a schedule cannot leave a stale
# exception here. The support umbrella (`support_complete_pipeline.py`) IS
# scheduled and is therefore in the wait set, not here.
ARM_NO_SCHEDULE_DAGS="${ARM_NO_SCHEDULE_DAGS:-support_ingest_api support_dbt}"
# (the scheduler creates a catch-up run seconds after the unpause, so a single
# empty reading immediately after it proves nothing — same reasoning as the
# phase-6 drain's DRAIN_SETTLE_S)

armed_dag_sql() {  # -> 'a','b',… for ARMED_DAGS (word-split on purpose)
  local dag out=""
  for dag in $ARMED_DAGS; do out="${out:+$out,}'$dag'"; done
  printf '%s' "$out"
}

arm_only_dag_sql() {  # -> 'a','b',… for ARM_ONLY_DAGS
  local dag out=""
  for dag in $ARM_ONLY_DAGS; do out="${out:+$out,}'$dag'"; done
  printf '%s' "$out"
}

arm_slot() {  # unpause ARMED_DAGS; print "<dag_id>|<t|f>" rows
  # rc 2 = the dag table could not be read (the arm is then UNVERIFIED, which is
  # not the same as armed — the at-rest guard treats an unreadable state store
  # the same way).
  local dag
  for dag in $ARMED_DAGS; do
    # `airflow dags unpause` filters on PAUSED rows: for a name this instance
    # does not have it prints "No paused DAGs were found" and exits 0, so the
    # read-back below is what proves the set, never this exit code.
    docker exec airflow-apiserver bash -c "airflow dags unpause -y $dag" >/dev/null 2>&1 || true
  done
  # Render the flag in SQL, never by letting psql pick a spelling: `psql -tA`
  # prints a bare boolean as t/f, but `dag_id || '|' || is_paused` casts it
  # through anynonarray and yields "false"/"true" — measured on test/107, where
  # this phase's first live run read all nine armed rows as MISSING for exactly
  # that reason.
  docker exec postgres psql -U postgres -d airflow -tAc \
    "select dag_id || '|' || case when is_paused then 't' else 'f' end
       from dag where dag_id in ($(armed_dag_sql))" 2>/dev/null
}

phase_arm() {
  echo "=== Phase 9: ARM (a cycle must leave the slot provisioned) ==="
  local rows rc=0 dag state unpaused=0 paused="" missing=""
  local before after new_runs inflight elapsed=0 covered want absent="" seen

  # The run set BEFORE the unpause, so "the runs this phase created" is a diff
  # and not a guess at a timestamp (dag_run.start_date is null while queued).
  before=$(docker exec postgres psql -U postgres -d airflow -tAc \
    "select run_id from dag_run where dag_id in ($(arm_only_dag_sql))" 2>/dev/null) || before=""

  rows=$(arm_slot) || rc=$?
  if [ "$rc" != 0 ]; then
    echo "  UNVERIFIED: the dag table could not be read, so the arm was NOT checked"
    fail "arm DAGs"
    return
  fi
  for dag in $ARMED_DAGS; do
    state=$(printf '%s\n' "$rows" | awk -F'|' -v d="$dag" '$1 == d { print $2; exit }')
    # t/f is what arm_slot renders; true/false is what a raw `|| is_paused`
    # returns. Both spellings are accepted so a future edit that drops the CASE
    # cannot turn every armed DAG into a phantom MISSING.
    case "$state" in
      f|false) unpaused=$((unpaused + 1)) ;;
      t|true)  paused="$paused $dag" ;;
      *)       missing="$missing $dag" ;;
    esac
  done
  [ -n "$paused" ]  && echo "  PAUSED$paused — the row exists but is_paused is still true"
  [ -n "$missing" ] && echo "  MISSING$missing — not a DAG in this instance (the unpause cannot see that)"
  if [ -z "$paused" ] && [ -z "$missing" ]; then
    pass "armed DAG set ($unpaused/$unpaused unpaused — the reading deploy.sh --inspect makes)"
  else
    fail "arm DAGs"
  fi

  # The arm-only names that can mint a catch-up run: ARM_ONLY minus the
  # schedule=None pair. Waiting on an unscheduled DAG can only spend the whole
  # grace window and then report a false absence; the arm above still covers it.
  local catchup="" catchup_want
  for dag in $ARM_ONLY_DAGS; do
    case " $ARM_NO_SCHEDULE_DAGS " in *" $dag "*) continue ;; esac
    catchup="$catchup $dag"
  done
  catchup="${catchup# }"
  catchup_want=$(printf '%s\n' $catchup | grep -c .)

  # The scheduled-only DAGs were paused until this phase, so unpausing them mints
  # their catch-up runs. Wait for those and assert the OUTCOME — a run left red at
  # birth is a defect in the code under test, not a scheduling detail (the rule
  # phase 6 applies to grocery_retention). Absence is a NOTE: whether the
  # scheduler mints one is Airflow's business, and the arm above still stands.
  want=$catchup_want
  while [ "$elapsed" -lt $((ARM_MAX_MIN * 60)) ]; do
    after=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select dag_id || ' ' || run_id || ' ' || state from dag_run where dag_id in ($(arm_only_dag_sql))" 2>/dev/null) || after=""
    new_runs=$(printf '%s\n' "$after" | awk -v before=" $(printf '%s ' $before)" \
      'NF && index(before, " " $2 " ") == 0')
    inflight=$(printf '%s\n' "$new_runs" | awk '$3 ~ /^(running|queued)$/')
    covered=$(printf '%s\n' "$new_runs" | awk 'NF { print $1 }' | sort -u | grep -c .)
    if [ -z "$inflight" ]; then
      # Stop once every scheduled-only DAG has minted a run, or after ARM_GRACE_S
      # if some did not. The scheduler mints these seconds apart, so breaking at
      # the FIRST one would report a partial arm (measured: freshness and
      # metadata_maintenance appeared together, the daily export ~30 s later).
      [ "${covered:-0}" -ge "$want" ] && break
      [ "$elapsed" -ge "$ARM_GRACE_S" ] && break
    else
      echo "  ARM: waiting on $(printf '%s' "$inflight" | tr '\n' ';') (${elapsed}s)"
    fi
    sleep "$ARM_POLL_S"; elapsed=$((elapsed + ARM_POLL_S))
  done
  if [ -z "$new_runs" ]; then
    echo "  NOTE: no catch-up run was minted for the scheduled-only DAGs —"
    echo "        the scheduler creates one on unpause, so this cycle did not"
    echo "        exercise them; the arm itself is unaffected"
    return
  fi
  printf '%s\n' "$new_runs" | sed 's/^/  arm run: /'
  seen=$(printf '%s\n' "$new_runs" | awk 'NF { print $1 }')
  for dag in $catchup; do
    # `grep <<< "$seen"`, not `printf '%s\n' "$seen" | grep -qx`: under `set -o
    # pipefail` grep's early exit kills the writer and the pipeline reports 141
    # for a MATCH, which turned an armed DAG into a misleading "no catch-up run
    # was minted" NOTE on a loaded host (t_3229d512, infra pitfall 30).
    grep -qx -- "$dag" <<< "$seen" || absent="$absent $dag"
  done
  [ -n "$absent" ] && echo "  NOTE: no catch-up run was minted for$absent (the arm still stands)"
  if printf '%s\n' "$new_runs" | awk '$3 == "failed" { f=1 } END { exit !f }'; then
    fail "arm catch-up runs ended failed"
  elif printf '%s\n' "$new_runs" | awk '$3 ~ /^(running|queued)$/ { f=1 } END { exit !f }'; then
    echo "  still in flight after ${ARM_MAX_MIN}m: the cycle gives up rather than wait longer"
    fail "arm catch-up runs still in flight"
  else
    pass "arm catch-up run(s) green"
  fi
}

# --- 9b: the support dashboard (t_e6470d88) ---------------------------------
# `support_complete_pipeline` now ends in a Superset seed task: the catch-up run
# phase 9 just waited for builds `mart_support_*` and THEN creates the Contact
# Center Operations dashboard. Before that task, the only caller of
# `create_support_ops_dashboard.py` was the one-shot `superset-setup` at stack
# start, which runs BEFORE the support chain's first run and therefore DEFERs
# on a fresh slot — the dashboard was absent until someone re-ran the seed by
# hand. Assert the outcome the way the tile sees it: the seeded dashboard's own
# charts replay through /api/v1/chart/data and return rows. The chart count is
# 15 since t_474c3b27 (it was 12); `verify_dashboard_charts.py` prints it, so a
# new tile fails this gate until the literal below is moved with it.
phase_support_dashboard() {
  echo "=== Phase 9b: SUPPORT DASHBOARD (the umbrella's seed task) ==="
  local out rc pw
  if ! docker exec superset python3 -c "import requests" >/dev/null 2>&1; then
    echo "  NOT RUN: the superset container has no requests module — no chart-data verdict"
    fail "support dashboard chart data"
    return
  fi
  pw="$(awk -F= '$1=="SUPERSET_ADMIN_PASSWORD"{print substr($0,index($0,"=")+1); exit}' \
          "$DATALAB/global.env" 2>/dev/null)"
  if [ -z "$pw" ]; then
    echo "  NOT RUN: SUPERSET_ADMIN_PASSWORD is missing from $DATALAB/global.env"
    fail "support dashboard chart data"
    return
  fi
  docker cp "$DATALAB/superset/verify_dashboard_charts.py" superset:/tmp/verify_dashboard_charts.py >/dev/null 2>&1
  out=$(printf '%s\n' "$pw" | docker exec -i superset python3 /tmp/verify_dashboard_charts.py \
          --slug support-operations --pw-stdin 2>&1); rc=$?
  printf '%s\n' "$out" | grep -E "^(===|  (PASS|FAIL)|OK |FAIL |no )" | head -20 | sed 's/^/  /'
  if [ "$rc" = 0 ] && grep -q "OK every chart on 1 dashboard(s) returns data (15 chart(s))" <<<"$out"; then
    pass "support dashboard chart data (support-operations 15/15)"
  else
    fail "support dashboard chart data (support-operations — see above)"
  fi
}

# --- main -----------------------------------------------------------------

echo "full-cycle.sh | tag=$RUN_TAG wipe=$WIPE log=$LOG_FILE"
if [ "$VERIFY_ONLY" = true ]; then
  phase_verify
else
  phase_stop
  phase_wipe
  phase_reseed
  phase_start
  phase_backfill
  phase_pipeline
  phase_seed_superset
  phase_verify
  # Arming is a property of the SLOT, not a data verdict: it runs last so the
  # scheduled-only DAGs' catch-up runs land on a populated slot, and only when
  # the pipeline produced a data layer — arming exec_report_s3_export over a
  # failed/empty cycle would mint a red run and then dress the failure up as
  # `provisioned=yes`. A failed cycle leaves the slot unprovisioned, which is
  # what `deploy.sh --inspect` should say (infra/slots.md § Armed DAGs).
  if [ "$PIPELINE_OK" = 1 ]; then
    phase_arm
    # 9b runs after the arm's catch-up wait: the support umbrella's minted run
    # is what seeds the Contact Center Operations dashboard now, and this gate
    # proves the freshly seeded dashboard's charts return rows (t_e6470d88).
    phase_support_dashboard
  else
    echo "=== Phase 9: ARM (skipped: the pipeline did not complete) ==="
    echo "  NOTE: the armed DAG set was NOT applied. The slot is not provisioned"
    echo "        (correctly — the data layer was never built); a provisioning"
    echo "        deploy, or a clean cycle, is the repair."
  fi
fi

echo
if [ -z "$FAILED" ]; then
  echo "OVERALL: PASS — e2e full cycle clean"
  exit 0
else
  echo "OVERALL: FAIL — failed phases:$FAILED"
  echo "Any fix made during this run invalidates it: fold into repo, commit, RESTART."
  exit 1
fi
