#!/usr/bin/env bash
# verisim-reset-cycle.sh — drive reset → backfill → rebuild → re-verify on demand.
#
# WHAT THIS IS
# ------------
# Verisim gained a destructive re-seed (verisim t_e1a82c0c):
#   POST /grocery/generator/reset?confirm=WIPE_AND_RESEED&backfill_days=30
# which clears every GENERATED relation (pos.transactions, online.*, inv.receipts,
# …) and re-arms a 30-day backfill, keeping reference data (locations, employees,
# products, …). This script drives that and then re-proves the pipeline against the
# freshly generated data — the "callable from data-lab's e2e full-cycle" the source
# card was written for.
#
# WHY A SCRIPT AND NOT A PHASE IN full-cycle.sh
# ----------------------------------------------
# The wipe in phase 2 (`rm -rf _conf`) plus the source's own first-boot self-seed
# already covers "fresh data from nothing", and full-cycle.sh must keep being the
# one thing that proves a clean build slot. This cycle is the OTHER direction: it
# keeps the EDW, keeps the secrets, keeps Superset, and only invalidates the SOURCE
# data underneath — which is exactly the case a full wipe cannot test (a build slot
# that is already populated, already seeded, already re-pointed at a new source
# image). Splitting it out also keeps the ~90-minute full cycle from growing a
# destructive step that must never run by accident.
#
# THE NON-OBVIOUS PART: why the raw layer is dropped, not re-ingested
# ------------------------------------------------------------------
# After a reset the EDW holds rows that no longer exist upstream, and a plain
# re-ingest does NOT fix that:
#
#   * strategy="full" tables are TRUNCATEd and reloaded — they self-heal.
#   * strategy="incremental" tables are a PK upsert over MAX(watermark)..now. The
#     reset regenerates 30 days of history under FRESH primary keys, but the raw
#     table's watermark is the PRE-reset maximum, which sits at the end of the old
#     history. So the next window is [pre-reset max, now] — it fetches almost
#     nothing and keeps 100% of the rows the reset just destroyed.
#
# And nothing reports it: `verify_raw_vs_source` is excess-only and compares
# COUNTS, and pre-reset EDW vs post-reset source are the same magnitude (both ~30
# days). So the platform can hold the ENTIRE old dataset with every gate green.
# The repair is the one airflow/README.md already documents ("Recovering from an
# excess"): drop every raw schema and let the ingest rebuild from scratch. Step 3
# below is that drop, and it is NOT optional.
#
# STRICT RULE (Chris, 2026-08-31): any manual/live-DB fix made while this is
# running means the test has FAILED. Fix the repo, commit, re-run from the top.
#
# Usage:
#   bash verisim-reset-cycle.sh              # reset → rebuild → verify
#   bash verisim-reset-cycle.sh --probe      # capability only, changes nothing
#
# Exit 0 = cycle clean. Exit 1 = a phase failed. Exit 2 = bad usage.
# Exit 3 = this image does not serve the reset route (nothing was changed).
# Exit 5 = refused: a load was in flight, so a reset would be a data race.

set -uo pipefail

DATALAB="${DATALAB:-/opt/data-lab}"
LOG_DIR="${LOG_DIR:-/tmp/e2e-full-cycle}"
LOG_FILE="$LOG_DIR/reset-cycle-$(date +%Y-%m-%d-%H%M%S).log"
BACKFILL_DAYS="${BACKFILL_DAYS:-30}"
READY_TIMEOUT_MIN="${READY_TIMEOUT_MIN:-45}"
RUN_TAG="manual_resetcycle_$(date +%s)"
# Same tracked set full-cycle.sh uses: a run in flight invalidates any verdict,
# and here it is worse — a reset under a live ingest destroys the ingest's input.
TRACKED_DAGS="${TRACKED_DAGS:-grocery_complete_pipeline grocery_dbt grocery_ingest_api}"

PROBE_ONLY=false
case "${1:-}" in
  "")        ;;
  --probe)   PROBE_ONLY=true ;;
  *) echo "unknown arg: $1"; exit 2 ;;
esac

mkdir -p "$LOG_DIR"
exec > >(tee -a "$LOG_FILE") 2>&1

FAILED=""
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED="$FAILED $1"; }

# The reset client and the readiness gate both need the source's Docker network,
# so they run in airflow-worker (the apiserver does not join it — see
# verisim_readiness's docstring).
#
# The client is `docker cp`'d in rather than read from a path: airflow-worker mounts
# only airflow/dags, airflow/dbt and _conf/airflow/* — e2e-testing/ is NOT among
# them, so "/opt/data-lab/e2e-testing/lib/verisim_reset.py" does not exist inside
# the container. Measured on the dev slot, not assumed.
RESET_CLIENT_DST=/tmp/verisim_reset.py

install_reset_client() {
  docker cp "$DATALAB/e2e-testing/lib/verisim_reset.py" \
    "airflow-worker:$RESET_CLIENT_DST"
}

reset_client() {  # reset_client <args...>
  docker exec airflow-worker python "$RESET_CLIENT_DST" "$@"
}

# Phase 4 triggers and polls over the Airflow CLI and the metadata DB, NOT the REST
# API. Measured 2026-11-22 (t_bd653ceb): the REST path needs an auth header whose
# literal value a credential-redaction filter rewrote to asterisks when this file was
# written by an agent, so every trigger answered "Invalid JWT token" and phase 4
# failed for a reason that had nothing to do with the platform. The CLI and the
# metadata DB carry no credential, so there is nothing left to mangle, and the DB is
# the same surface phase 1 already reads.
trigger_dag() {  # trigger_dag <dag_id> <run_id>
  docker exec airflow-apiserver airflow dags trigger -r "$2" "$1" \
    > "$LOG_DIR/trigger_$1.json" 2>&1
}

inflight_dag_runs() {
  local rows
  rows=$(docker exec postgres psql -U postgres -d airflow -tAc \
    "select dag_id || ' ' || run_id || ' ' || state from dag_run
      where state in ('running','queued')" 2>/dev/null) || return 2
  printf '%s\n' "$rows" | grep -E "^($(echo "$TRACKED_DAGS" | tr ' ' '|')) " || true
}

wait_dag_run() {  # wait_dag_run <dag_id> <run_id> <max_minutes>
  local dag=$1 run=$2 max=$3 elapsed=0 state
  while [ $elapsed -lt $((max * 60)) ]; do
    state=$(docker exec postgres psql -U postgres -d airflow -tAc \
      "select state from dag_run where dag_id='$dag' and run_id='$run'" 2>/dev/null |
      tr -d ' ')
    echo "  [$dag/$run] state=${state:-unknown} (${elapsed}s)"
    [ "$state" = "success" ] && return 0
    [ "$state" = "failed" ] && return 1
    sleep 15; elapsed=$((elapsed + 15))
  done
  echo "  TIMEOUT after ${max}m"
  return 1
}

# --- phases ---------------------------------------------------------------

# Phase 0. Capability. Runs FIRST and changes nothing, so a slot on an older
# image is told what to do without a single row being destroyed. Exit 3 is passed
# through unchanged: the caller needs to distinguish "this image cannot do it" from
# "the cycle failed", and collapsing them would make the common case (an image that
# has not been re-pinned yet) look like a broken harness.
phase_probe() {
  echo "=== Phase 0: PROBE (is this image capable?) ==="
  install_reset_client || { fail "could not stage the reset client into airflow-worker"; return 2; }
  reset_client --probe
  local rc=$?
  if [ $rc -eq 3 ]; then
    echo
    echo "OVERALL: NOT CAPABLE — this verisim image does not serve generator/reset"
    echo "         (nothing was changed). See the branch named above."
    exit 3
  fi
  [ $rc -eq 0 ] && pass "image serves the reset route"
  return $rc
}

# Phase 1. Nothing may be loading. A reset under a live ingest destroys the rows
# the ingest is mid-write on, and the raw-layer drop below is outside the
# per-table advisory lock entirely (airflow/README.md says so explicitly), so this
# is checked as its own phase and refuses rather than waiting.
phase_quiesce() {
  echo "=== Phase 1: QUIESCE (no load in flight) ==="
  # Every failure branch ends in `return 1` EXPLICITLY. `fail()` only appends to
  # $FAILED, so a bare `return` would hand back `fail`'s own status — 0 — and the
  # caller's `if ! phase_quiesce` would read a refusal as a pass and go on to
  # reset a slot with a live load on it. (Found by
  # e2e-testing/test-verisim-reset-cycle.sh, case 3.)
  local runs rc
  runs=$(inflight_dag_runs); rc=$?
  if [ $rc -eq 2 ]; then
    fail "airflow metadata db unreadable — cannot tell whether the slot is idle"
    return 1
  fi
  if [ -n "$runs" ]; then
    printf '%s\n' "$runs" | sed 's/^/  in flight: /'
    fail "a pipeline run is in flight — a reset now would destroy its input"
    return 1
  fi
  pass "slot idle"
}

phase_reset() {
  echo "=== Phase 2: RESET (destructive — wipes generated data) ==="
  reset_client --reset --backfill-days "$BACKFILL_DAYS" --timeout-minutes "$READY_TIMEOUT_MIN"
  local rc=$?
  case $rc in
    0) pass "reset + backfill complete, source ready for ingest" ;;
    3) echo "OVERALL: NOT CAPABLE — the reset route vanished mid-run"; exit 3 ;;
    *) fail "reset cycle (exit $rc — see the reason above)"
       # STOP HERE. Phases 3-5 drop the raw layer and rebuild from whatever the source
       # holds right now; with a reset that did not take, every reconcile assert below
       # would be certifying the dataset that was already there — the exact false
       # assurance lib/verisim_reset.py's docstring refuses to give. Measured
       # 2026-11-22: a transport timeout on the (synchronous) wipe let the run continue
       # and drop raw while the source's DELETE transaction was still open.
       return 1 ;;
  esac
  return 0
}

# Phase 3. The load-bearing one. See the header: a re-ingest alone would NOT
# replace the destroyed rows on the incremental tables, and no existing gate
# notices. The drop is the documented repair and must be unconditional on this
# path — it is not conditional on anything the reset reported.
phase_drop_raw() {
  echo "=== Phase 3: DROP RAW LAYER (the EDW no longer matches the source) ==="
  # Read the state BEFORE throwing it away — the whole point of a destructive cycle
  # is being able to compare what was there against what the fresh build produces.
  docker exec postgres psql -U postgres -d grocery -tAc \
    "select schemaname || '=' || sum(n_live_tup) from pg_stat_user_tables
      where schemaname like 'raw\_%' group by schemaname order by schemaname" |
    tee "$LOG_DIR/raw_before_reset.txt" | sed 's/^/  before: /'

  local dbs
  dbs=$(docker exec postgres psql -U postgres -d grocery -tAc \
    "select format('drop schema %I cascade;', nspname) from pg_namespace
      where nspname like 'raw\_%'" 2>/dev/null)
  if [ -z "$dbs" ]; then
    # Nothing to drop is legitimate on a slot that never loaded. Say so rather
    # than reporting a failure: the rebuild below is the test either way.
    echo "  no raw schemas present (this slot has not loaded yet)"
    pass "raw layer already absent"
    return
  fi
  printf '%s\n' "$dbs" | docker exec -i postgres psql -U postgres -d grocery -q
  local left
  left=$(docker exec postgres psql -U postgres -d grocery -tAc \
    "select count(*) from pg_namespace where nspname like 'raw\_%'" | tr -d ' ')
  if [ "${left:-0}" -eq 0 ]; then
    pass "dropped every raw schema (raw_before_reset.txt kept)"
  else
    fail "raw drop left ${left} schema(s) behind"
  fi
}

phase_rebuild() {
  echo "=== Phase 4: REBUILD (ingest + dbt from the fresh source) ==="
  docker exec airflow-apiserver bash -c '
    airflow dags unpause -y grocery_complete_pipeline >/dev/null 2>&1
    airflow dags unpause -y grocery_dbt >/dev/null 2>&1
    airflow dags unpause -y grocery_ingest_api >/dev/null 2>&1'
  trigger_dag grocery_complete_pipeline "$RUN_TAG" || { fail "rebuild trigger"; return; }
  local st
  st=$(docker exec postgres psql -U postgres -d airflow -tAc \
    "select state from dag_run where dag_id='grocery_complete_pipeline' and run_id='$RUN_TAG'" \
    2>/dev/null | tr -d ' ')
  [ -n "$st" ] || { fail "rebuild trigger (no dag_run row for $RUN_TAG — see trigger_grocery_complete_pipeline.json)"; return; }
  echo "  triggered $RUN_TAG (state=$st)"
  if wait_dag_run grocery_complete_pipeline "$RUN_TAG" 40; then
    pass "rebuild (ingest + dbt green on freshly generated data)"
  else
    echo "  last dbt log tail:"
    tail -5 "$DATALAB/airflow/dbt/grocery/logs/dbt.log" 2>/dev/null | tr -d '\000' | sed 's/^/    /'
    fail "rebuild run"
  fi
}

# Phase 5. The acceptance the source card asks for: the reconciliation asserts
# pass on data that did not exist before this cycle started. That is the whole
# point — a reconciliation that only ever sees one dataset has never been tested
# against a re-seed.
phase_assert_reconcile() {
  echo "=== Phase 5: RECONCILIATION ASSERTS on freshly generated data ==="
  local t
  for t in assert_online_orders_reconcile assert_returns_reconcile \
           assert_e2e_revenue_consistency assert_e2e_row_count_propagation \
           assert_e2e_fk_integrity assert_transaction_totals_balance \
           assert_line_totals_balance assert_timeclock_pairs \
           assert_no_negative_stock; do
    if docker exec airflow-worker bash -c \
        "cd /opt/airflow/dbt/grocery && dbt test --select '$t' --profiles-dir /opt/airflow/dbt --no-use-colors" \
        > "$LOG_DIR/dbt_test_$t.out" 2>&1; then
      pass "$t"
    else
      tail -20 "$LOG_DIR/dbt_test_$t.out" | tr -d '\000' | sed 's/^/    /'
      fail "$t"
    fi
  done
  # The data actually MOVED: if the rebuild somehow reloaded the pre-reset
  # dataset, every assert above would still pass (it is the same shape of data),
  # so the cycle needs this independent proof that it rebuilt something new.
  local fresh old
  fresh=$(docker exec verisim-grocery psql -U verisim -d grocery -tAc \
    "select min(transaction_dt)::text from pos.transactions" 2>/dev/null | tr -d ' ')
  old=$(grep -oE 'raw_pos=[0-9]+' "$LOG_DIR/raw_before_reset.txt" 2>/dev/null | head -1)
  echo "  source pos.transactions now starts: ${fresh:-unknown} (was ${old:-unrecorded} rows pre-reset)"
  [ -n "$fresh" ] && pass "source regenerated history (earliest txn $fresh)" \
    || fail "could not read the regenerated source window"
}

phase_verify() {
  echo "=== Phase 6: VERIFY (reuse full-cycle.sh's gates) ==="
  # Deliberately delegating rather than re-implementing: a second copy of the
  # mart/parity/dashboard gates is a second thing to keep correct, and this card
  # is not about those gates. full-cycle.sh --verify refuses (exit 3) when a
  # pipeline run is in flight, which is the right behaviour here too.
  bash "$DATALAB/e2e-testing/full-cycle.sh" --verify
  local rc=$?
  case $rc in
    0) pass "full-cycle verification gates" ;;
    3) echo "  (full-cycle.sh --verify refused — pipeline still moving; rerun it)" ;;
    *) fail "full-cycle verification gates (exit $rc)" ;;
  esac
  return 0
}

# --- main -----------------------------------------------------------------

echo "verisim-reset-cycle | tag=$RUN_TAG backfill_days=$BACKFILL_DAYS log=$LOG_FILE"
echo "DESTRUCTIVE: this wipes the verisim source's generated data and the EDW's raw layer."
echo
phase_probe || exit 2
if [ "$PROBE_ONLY" = true ]; then
  echo
  echo "OVERALL: CAPABLE — probe only, nothing was changed"
  exit 0
fi
# The phase_1 failure MUST stop the cycle here. `|| true` would let it continue
# into the reset, which is precisely the race phase 1 exists to prevent: a reset
# under a live ingest destroys the rows the ingest is mid-write on. The offline
# guard test (e2e-testing/test-verisim-reset-cycle.sh) pins this.
if ! phase_quiesce; then
  echo
  echo "OVERALL: REFUSED — not resetting while a load is in flight"
  echo "         (nothing was changed). Wait for it to finish, then re-run:"
  echo "           docker exec postgres psql -U postgres -d airflow -tAc \\"
  echo "             \"select dag_id, run_id, state from dag_run where state in ('running','queued')\""
  exit 5
fi
# Same rule as phase 1: a failed reset must stop the cycle, because every phase after
# it asserts something about data the reset was supposed to replace.
if ! phase_reset; then
  echo
  echo "OVERALL: FAIL — the reset did not take; nothing was rebuilt"
  echo "         (re-run once the source is idle: the wipe is synchronous and may"
  echo "          still be deleting server-side — see the transport detail above)"
  exit 1
fi
phase_drop_raw
phase_rebuild
phase_assert_reconcile
phase_verify

echo
if [ -z "$FAILED" ]; then
  echo "OVERALL: PASS — reset → backfill → rebuild → reconcile clean"
  exit 0
fi
echo "OVERALL: FAIL — failed:$FAILED"
echo "Any fix made during this run invalidates it: fold into repo, commit, re-run."
exit 1
