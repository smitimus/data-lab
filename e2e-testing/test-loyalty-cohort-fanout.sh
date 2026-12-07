#!/usr/bin/env bash
# Does the mart_loyalty_cohort fan-out guard fire on the defect and pass on the fix?
# (t_fd20999f)
#
# Why this exists. The fan-out was INSIDE one group by, so the model's grain was
# always intact — one row per member_id, all member_ids unique, and the row count
# equal to the member count. Every row-count, band and uniqueness test in this
# project passes on the fanned model; that is why a 34x overstatement on a
# published revenue measure survived a layer rebuilt many times. So the guard is
# verified the only way it can be: against the real defect, not against a
# reimplementation of it.
#
# What this runs (real dbt, real Postgres, scratch schema):
#   1 the defect   — build the DEPLOYED mart_loyalty_cohort, then run the new
#                    assert_loyalty_cohort_spend_reconciles. It MUST FAIL, and the
#                    failing rows must name the 34x.
#   2 the fix      — build the CANDIDATE model over the same inputs, run the SAME
#                    test. It MUST PASS with zero rows.
#   3 no residue   — the scratch schema and the container-side project copy are
#                    gone afterwards; the deployed mart/staging schemas were never
#                    written to (the models land in PROBE_SCHEMA).
#
# IT LIVES HERE BECAUSE IT IS THE EVIDENCE, NOT A UNIT TEST. A guard for a defect
# that has already shipped can only be shown to work by running it against the
# defect, and that needs real dbt against a real Postgres — same shape and same
# scratch-schema discipline as test-staging-view-swap.sh (t_b48af51f), which this
# follows.
#
# Only the `mart` schema is retargeted. The guard also reads
# stg_pos_loyalty_point_transactions, and staging is left pointing at the
# DEPLOYED schema — a read. So the deployed staging and intermediate layers are
# never rebuilt either. `dbt run --select <model>` builds only the named models,
# not their parents, which is what keeps that true.
#
# usage: bash test-loyalty-cohort-fanout.sh [--candidate-src <dir>] [--defect-src <file>] [--keep] [--dry-run]
#   --candidate-src  dbt project holding the candidate model + test, in
#                    PATH-AS-SEEN-BY-THE-CONTAINER terms. Overlaid on a copy of the
#                    deployed project, so a candidate tree can be probed without
#                    installing it — dbt_packages/ and the dbt version stay as the
#                    image has them. It is read by `docker cp`, so it must be a path
#                    ON THE HOST (e.g. this checkout's
#                    airflow/dbt/grocery), not one inside airflow-worker.
#                    Default: the deployed tree, i.e. this file's own repo copy.
#   --defect-src     the PRE-FIX model file the guard must fire on, default
#                    e2e-testing/fixtures/mart_loyalty_cohort.prefanout.sql — the
#                    verbatim blob at d7fe953^ (sha256 pinned below). It has to be a
#                    pinned fixture rather than "whatever is deployed": once the fix
#                    shipped, the deployed model IS the fix, so step 1 on the deployed
#                    copy would score the guard as failing to fail (t_bfa91143
#                    measured exactly that premise). The fixture is overlaid on a
#                    copy of the deployed project, so nothing installed is edited.
#   --keep           leave the container-side project copy and the schema in place
#   --dry-run        print the plan and exit (no dbt, no schema)
#
# Run on the slot host (needs docker + the `postgres` and `airflow-worker`
# containers of a data-lab stack, with the raw_* layer already loaded).
set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CANDIDATE_SRC="${CANDIDATE_SRC:-}"
# The pre-fan-out model, pinned by content. d7fe953 rewrote mart_loyalty_cohort;
# this is the blob immediately before it (65 lines, no member_txns CTE).
DEFECT_SRC="${DEFECT_SRC:-$SCRIPT_DIR/fixtures/mart_loyalty_cohort.prefanout.sql}"
DEFECT_SHA256="b30ff548d790a8d885db6b9b713579370cfa10fc2c34ec7047ab78b154a94e00"
DEPLOYED="/opt/airflow/dbt/grocery"
PROFILES_DIR="/opt/airflow/dbt"
KEEP=0
DRY_RUN=0

while [ $# -gt 0 ]; do
  case "$1" in
    --candidate-src) CANDIDATE_SRC="$2"; shift 2 ;;
    --defect-src)    DEFECT_SRC="$2"; shift 2 ;;
    --keep)          KEEP=1; shift ;;
    --dry-run)       DRY_RUN=1; shift ;;
    *) echo "unknown arg: $1"; exit 2 ;;
  esac
done

# No --candidate-src given: probe the repo tree this script ships in, which is the
# usual case (run from a checkout to prove what is being proposed).
if [ -z "$CANDIDATE_SRC" ]; then
  CANDIDATE_SRC="$SCRIPT_DIR/../airflow/dbt/grocery"
fi

# The defect fixture is the evidence. Refuse (exit 2 — nothing was measured) rather
# than probe some other model if it is missing or has been edited.
[ -f "$DEFECT_SRC" ] || { echo "REFUSED: defect fixture not found: $DEFECT_SRC"; exit 2; }
defect_sha=$(sha256sum "$DEFECT_SRC" | cut -d' ' -f1)
if [ "$defect_sha" != "$DEFECT_SHA256" ]; then
  echo "REFUSED: the defect fixture changed (sha256 $defect_sha, pinned $DEFECT_SHA256)."
  echo "         It is the historical blob at d7fe953^; the pin and this suite's"
  echo "         premise have to move together, so nothing was measured."
  exit 2
fi

# A fresh schema per run: this suite must never be the reason a slot is dirty,
# and two runs of it may not share a namespace.
PROBE_SCHEMA="${PROBE_SCHEMA:-tfd2_fanout_$$}"
LOG_DIR="${LOG_DIR:-/tmp/t_fd20999f-loyalty-fanout}"
LOG_FILE="$LOG_DIR/loyalty-fanout-$(date +%Y%m%d-%H%M%S).log"
WORK=""                      # container-side project copy (set in prep)
DEPLOYED_WORK=""             # container-side copy holding the DEFECT model
# Every container-side path the EXIT trap names must exist as a VARIABLE from the
# moment the trap is armed, not only once its line has been reached. cleanup() is
# installed before the --dry-run exit and before prep, so it reads CAND_STAGED while
# the script is still under `set -u` and the variable has never been assigned -- which
# aborts the script INSIDE the trap. The symptom is the worst shape this harness can
# produce: --dry-run prints its full plan and the intended verdict line
# "LOYALTY FAN-OUT: DRY RUN (nothing executed)" and then dies on an unbound variable
# instead of exiting 0. Declaring it here, empty, is what makes the trap's
# `[ -n "$CAND_STAGED" ]` test answer "nothing to clean up" honestly. (t_e39a08b1)
CAND_STAGED=""               # container-side copy holding the CANDIDATE overlay
FAILS=0
CHECKS=0

check() {   # check <label> <0=ok|1=bad>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() {  # check_eq <label> <want> <got>
  if [ "$2" = "$3" ]; then check "$1" 0; else check "$1 == $2 (got: $3)" 1; fi
}
info() { echo "  ..   $*"; }

psql_tAc() {  # psql_tAc <sql>  (grocery EDW, unaligned)
  docker exec postgres psql -U postgres -d grocery -tAc "$1" 2>/dev/null | tr -d '\r'
}
q() { psql_tAc "$1"; }

# q_num <sql> <label> — like q(), but a query that ERRORS or returns nothing when
# it should have returned a number is reported loudly instead of silently.
#
# Why this exists (t_b3f95161): a new assertion here was written against an
# unqualified table name, so psql raised "relation does not exist", and
# psql_tAc's `2>/dev/null` threw the message away. The variable came back EMPTY,
# which check_eq compared against "0" and reported as a failure — which is the
# lucky outcome. Had the expectation been "" the same broken query would have
# been recorded as a PASS. A silently-empty result and a real zero are
# indistinguishable at the call site unless something checks for it.
q_num() {  # q_num <sql> <label>
  local out
  out=$(psql_tAc "$1")
  case "$out" in
    ''|*[!0-9]*) echo "  !!   $2 returned a non-numeric result: '${out:-<empty>}'" >&2 ;;
  esac
  printf '%s' "$out"
}

count_in() {  # count_in <pattern> <file> — "0" when nothing matches (grep -c exits 1)
  grep -cE "$1" "$2" 2>/dev/null || true
}

# CLEANUP MUST NEVER BE THE THING THAT FAILS THE SUITE. It runs from an EXIT trap,
# and by the time step 3 is done `set -e` is back on (it is toggled off around the
# two guard invocations, whose rc is EXPECTED to be non-zero on the defect). A
# `[ -n "$VAR" ] && cmd` guard whose variable is empty evaluates false and returns
# 1, which under `set -e` aborts the script INSIDE the trap — so the run prints every
# assertion, all green, and then dies before printing the verdict and exit with a
# misleading rc. Hence the `|| true` on every conditional line and the explicit 0.
# The suite's exit status must be a function of the ASSERTIONS and nothing else.
cleanup() {
  if [ "$KEEP" = 1 ]; then
    info "--keep: leaving ${WORK:-<no copy>} and schema $PROBE_SCHEMA in place"
    return 0
  fi
  psql_tAc "drop schema if exists $PROBE_SCHEMA cascade" >/dev/null || true
  [ -n "$WORK" ] && docker exec airflow-worker rm -r -f "$WORK" >/dev/null 2>&1 || true
  [ -n "$DEPLOYED_WORK" ] && docker exec airflow-worker rm -r -f "$DEPLOYED_WORK" >/dev/null 2>&1 || true
  [ -n "$CAND_STAGED" ] && docker exec airflow-worker rm -r -f "$CAND_STAGED" >/dev/null 2>&1 || true
  return 0
}
trap cleanup EXIT

# dbt exits 0 when --select matches NOTHING ("Nothing to do. Try checking your model
# configs and model specification args"). That is the single most dangerous rc here:
# it reads as "the guard passed" when the guard never ran. So a dbt invocation whose
# log says it selected nothing is turned into a hard failure, and every test step
# asserts on the log CONTENT (which check names appeared, how many rows) rather
# than on rc alone.
dbt_selected() {  # dbt_selected <logfile> — 0 if dbt really ran something
  ! grep -qE 'does not match any enabled nodes|Nothing to do' "$1"
}

dbt_run() {  # dbt_run <label> <project-subdir> <dbt args…> — real dbt in airflow-worker, logged
  local label="$1"; shift
  local proj="$1"; shift
  echo
  echo "--- $label: (cd $proj && dbt $*)"
  docker exec airflow-worker bash -lc \
    "cd $proj && timeout 900 dbt $* --profiles-dir $PROFILES_DIR --no-use-colors" 2>&1 \
    | tee "$LOG_DIR/$label.dbt.log"
  return "${PIPESTATUS[0]}"
}

# --- plan / preflight ------------------------------------------------------

echo "=== mart_loyalty_cohort fan-out guard (t_fd20999f)"
echo "deployed:       $DEPLOYED"
echo "candidate-src:  $CANDIDATE_SRC"
echo "probe schema:   $PROBE_SCHEMA"
echo "log:            $LOG_FILE"
mkdir -p "$LOG_DIR"
exec > >(tee -a "$LOG_FILE") 2>&1

RAW_RELS=$(q "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
               where n.nspname ~ '^raw_' and c.relkind = 'r'")
info "raw_* relations in the EDW: ${RAW_RELS:-unreadable}"
if [ "${RAW_RELS:-0}" -lt 1 ]; then
  echo "FAIL  cannot probe: the models read raw_*/staging_* and there are none — load the slot first"
  echo; echo "LOYALTY FAN-OUT: FAIL ($FAILS of $CHECKS assertions)"; exit 1
fi
MEMBERS=$(q "select count(*) from staging.stg_pos_loyalty_members")
info "staging.stg_pos_loyalty_members: ${MEMBERS:-unreadable}"
if [ "${MEMBERS:-0}" -lt 1 ]; then
  echo "FAIL  cannot probe: staging.stg_pos_loyalty_members is empty"
  echo; echo "LOYALTY FAN-OUT: FAIL ($FAILS of $CHECKS assertions)"; exit 1
fi
if [ "$DRY_RUN" = 1 ]; then
  info "dry run: prep + 4 dbt invocations + assertions on $PROBE_SCHEMA"
  echo; echo "LOYALTY FAN-OUT: DRY RUN (nothing executed)"; exit 0
fi

# --- prep: a private copy of the project, in its own schema -----------------

WORK=$(docker exec airflow-worker mktemp -d /tmp/tfd2-fanout.XXXXXX | tr -d '\r')
DEPLOYED_WORK=$(docker exec airflow-worker mktemp -d /tmp/tfd2-defect.XXXXXX | tr -d '\r')
echo "container project copy (fix):    $WORK/grocery"
echo "container project copy (defect): $DEPLOYED_WORK/grocery"

docker exec airflow-worker bash -lc "
  set -e
  cp -a $DEPLOYED $WORK/grocery
  cp -a $DEPLOYED $DEPLOYED_WORK/grocery
  chmod -R u+w $WORK/grocery $DEPLOYED_WORK/grocery
" 2>&1 | tail -3

# THE CANDIDATE TREE MUST BE STAGED INTO THE CONTAINER, AND CANDIDATE_SRC IS A
# HOST PATH. There are two filesystems here — the slot host, where this script and
# the repo live, and airflow-worker, where the overlay and the dbt run happen, with
# its own /tmp. A path is therefore only meaningful relative to one of them, and
# getting it wrong fails SILENTLY and catastrophically: the overlay copies nothing,
# step 2 then rebuilds the DEPLOYED model instead of the candidate, and step 4
# reports the guard "passing" on a test dbt never selected ("Nothing to do", rc=0).
#
# So: CANDIDATE_SRC is read by `docker cp`, i.e. it must exist ON THE HOST. The
# overlay inside the container is fed from the staged copy, never from CANDIDATE_SRC
# directly. To probe a tree that only exists inside the container, stage it out
# first (docker cp airflow-worker:<path> .) — the assertions below will tell you
# plainly if any of this went wrong.
CAND_STAGED=$(docker exec airflow-worker mktemp -d /tmp/tfd2-cand.XXXXXX | tr -d '\r')
if [ ! -d "$CANDIDATE_SRC" ]; then
  echo "FAIL  candidate-src does not exist on the HOST: $CANDIDATE_SRC"
  echo "      (it is read by 'docker cp'; a container-side path is not visible here)"
  exit 2
fi
docker cp "$CANDIDATE_SRC/." "airflow-worker:$CAND_STAGED" 2>&1 | tail -2
check "prep: the candidate tree is reachable from inside the container" \
  "$([ -n "$(docker exec airflow-worker ls $CAND_STAGED/models/marts/mart_loyalty_cohort.sql 2>/dev/null)" ] && echo 0 || echo 1)"

# The DEFECT copy gets the PINNED pre-fix model and the new TEST. It used to keep
# the DEPLOYED model and rely on it being the fanned one — true when this suite was
# written, false the moment the fix shipped (the deployed model is now the fix, so
# step 1 would assert that the guard fails on a model it passes: measured red on
# CT106 at dc6b2c96). The FIX copy gets the candidate model too.
docker cp "$DEFECT_SRC" \
  "airflow-worker:$DEPLOYED_WORK/grocery/models/marts/mart_loyalty_cohort.sql" 2>&1 | tail -2
docker exec airflow-worker bash -lc "
  set -e
  cp $CAND_STAGED/tests/assert_loyalty_cohort_spend_reconciles.sql \
     $DEPLOYED_WORK/grocery/tests/
  cp -a $CAND_STAGED/. $WORK/grocery/
" 2>&1 | tail -3

# Assert the overlay landed, per copy. `member_txns` is the fix's marker CTE: the
# defect copy must NOT have it and the fix copy MUST, or the two steps measure the
# same model and the whole comparison is void. The defect copy's sha is then checked
# against the pin, so "the fixture was copied" is a measurement of the bytes.
DEF_HAS_FIX=$(docker exec airflow-worker grep -c 'member_txns' "$DEPLOYED_WORK/grocery/models/marts/mart_loyalty_cohort.sql" 2>/dev/null | tr -d '\r')
FIX_HAS_FIX=$(docker exec airflow-worker grep -c 'member_txns' "$WORK/grocery/models/marts/mart_loyalty_cohort.sql" 2>/dev/null | tr -d '\r')
check_eq "prep (defect): the pinned pre-fan-out model landed (no pre-aggregation)" "0" "${DEF_HAS_FIX:-0}"
DEF_STAGED_SHA=$(docker exec airflow-worker sha256sum \
  "$DEPLOYED_WORK/grocery/models/marts/mart_loyalty_cohort.sql" 2>/dev/null | cut -d' ' -f1 | tr -d '\r')
check_eq "prep (defect): the copied model is byte-identical to the pinned fixture" \
  "$DEFECT_SHA256" "$DEF_STAGED_SHA"
check "prep (fix): the candidate model carries the pre-aggregation" \
  "$([ "${FIX_HAS_FIX:-0}" -ge 1 ] && echo 0 || echo 1)"
DEF_HAS_TEST=$(docker exec airflow-worker ls "$DEPLOYED_WORK/grocery/tests/assert_loyalty_cohort_spend_reconciles.sql" 2>/dev/null)
FIX_HAS_TEST=$(docker exec airflow-worker ls "$WORK/grocery/tests/assert_loyalty_cohort_spend_reconciles.sql" 2>/dev/null)
check "prep (defect): the guard is overlaid on the deployed model" \
  "$([ -n "$DEF_HAS_TEST" ] && echo 0 || echo 1)"
check "prep (fix): the guard is present in the candidate tree" \
  "$([ -n "$FIX_HAS_TEST" ] && echo 0 || echo 1)"

# The isolation edits. Only the mart schema is retargeted; staging is left alone
# so the probe READS the deployed staging and never rebuilds it.
for proj in "$WORK/grocery" "$DEPLOYED_WORK/grocery"; do
  docker exec airflow-worker bash -lc "
    sed -i 's|^      +schema: mart\$|      +schema: $PROBE_SCHEMA|' $proj/dbt_project.yml
    sed -i 's|^target-path: \"target\"\$|target-path: \"target_probe\"|' $proj/dbt_project.yml
  " 2>&1 | tail -2
  inm=$(docker exec airflow-worker grep -c "^      +schema: $PROBE_SCHEMA\$" "$proj/dbt_project.yml" | tr -d '\r')
  check_eq "prep ($([ "$proj" = "$WORK/grocery" ] && echo fix || echo defect)): mart +schema retargeted to $PROBE_SCHEMA" "1" "$inm"
  intg=$(docker exec airflow-worker grep -c '^target-path: "target_probe"$' "$proj/dbt_project.yml" | tr -d '\r')
  check_eq "prep: target-path is private (no stale manifest)" "1" "$intg"
done

# The deployed schemas must still be intact AND untouched after the run; record
# the fingerprints now so "untouched" is a measurement, not an assertion.
FP_BEFORE=$(q "select (select count(*) from mart.mart_loyalty_cohort) || '/' ||
                   (select count(*) from staging.stg_pos_loyalty_members)")
info "deployed fingerprint before: $FP_BEFORE (mart cohort rows / staging members)"

# Does the candidate tree carry the guard?
check "prep: the candidate tree carries the new guard" \
  "$([ -f "$CANDIDATE_SRC/tests/assert_loyalty_cohort_spend_reconciles.sql" ] && echo 0 || echo 1)"

echo
echo "══════ step 1: the DEFECT — the deployed mart_loyalty_cohort + the new guard"
dbt_run 01-build-defect "$DEPLOYED_WORK/grocery" run --select mart_loyalty_cohort mart_loyalty_rfm
check_eq "1a dbt built both loyalty marts" "0" "$?"
DEFECT_ROWS=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort")
DEFECT_SPEND=$(q "select coalesce(sum(total_spend),0) from $PROBE_SCHEMA.mart_loyalty_cohort")
info "defect model: $DEFECT_ROWS rows, total_spend = $DEFECT_SPEND"
check "1b the defect model exists in the probe schema" \
  "$([ "${DEFECT_ROWS:-0}" -gt 0 ] && echo 0 || echo 1)"

# The guard MUST fail here. A passing guard on the defect is the one outcome that
# would make this whole exercise worthless, so it is checked explicitly.
#
# NO `set +e`/`set -e` AROUND THIS. The script runs under `set -uo pipefail` and
# deliberately NOT `set -e`: a non-zero rc is a normal, expected value here (this
# guard is SUPPOSED to fail), and `errexit` on a non-zero status in a trap or a
# subshell is how this suite first died printing all-green assertions and then
# exiting 1 with no verdict. Nothing needs errexit — every step's rc is captured
# explicitly and turned into an assertion.
dbt_run 02-guard-defect "$DEPLOYED_WORK/grocery" test --select assert_loyalty_cohort_spend_reconciles
GUARD_RC=$?
DEFECT_LOG="$LOG_DIR/02-guard-defect.dbt.log"
info "guard on the defect: rc=$GUARD_RC"
check "1c dbt actually RAN the guard (it was not an empty selection)" \
  "$(dbt_selected "$DEFECT_LOG" && echo 0 || echo 1)"
check "1d the guard FAILS on the fanned model (rc != 0)" \
  "$([ "$GUARD_RC" -ne 0 ] && echo 0 || echo 1)"
check "1e dbt recorded the guard as a failure" \
  "$([ "$(count_in 'assert_loyalty_cohort_spend_reconciles.*(failure|error|FAIL)' "$DEFECT_LOG")" -ge 1 ] \
     && echo 0 || echo 1)"
# dbt does NOT print a failing test's returned rows — it logs only
# "Got N results, configured to fail if != 0" (verified on CT107), so the log cannot
# attribute the failure to one of the guard's three checks. Attributing it is the
# point, so the per-check counts are measured directly against the probe schema with
# the guard's own three predicates. That is a measurement rather than a grep, and it
# is what distinguishes "the guard fired on the money" from "it fired on something
# incidental".
DEF_SPEND_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                   join $PROBE_SCHEMA.mart_loyalty_rfm r using (member_id)
                   where abs(coalesce(c.total_spend,0) - coalesce(r.monetary,0)) >= 0.01")
DEF_PTS_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                 join (select member_id, sum(points_earned) as n
                       from staging.stg_pos_loyalty_point_transactions group by 1) p
                   using (member_id)
                 where coalesce(c.lifetime_points_earned,0) <> coalesce(p.n,0)")
DEF_TIER_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                  join (select member_id, count(*) as n
                        from staging.stg_pos_loyalty_point_transactions group by 1) e
                  using (member_id)
                  where coalesce(c.tier_upgrades,0) > e.n")
info "guard rows on the defect, per check: total_spend=$DEF_SPEND_BAD points=$DEF_PTS_BAD tier_upgrades=$DEF_TIER_BAD"
check "1f the guard fired on total_spend (the headline measure)" \
  "$([ "${DEF_SPEND_BAD:-0}" -ge 1 ] && echo 0 || echo 1)"
check "1g the guard also fired on lifetime_points and tier_upgrades" \
  "$([ "${DEF_PTS_BAD:-0}" -ge 1 ] && [ "${DEF_TIER_BAD:-0}" -ge 1 ] && echo 0 || echo 1)"
# And the sum of the three must be what dbt reported, so the guard's own row count
# is accounted for rather than merely non-zero.
DEF_GUARD_ROWS=$(q "select (select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                               join $PROBE_SCHEMA.mart_loyalty_rfm r using (member_id)
                               where abs(coalesce(c.total_spend,0) - coalesce(r.monetary,0)) >= 0.01)
                        + (select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                           join (select member_id, sum(points_earned) as n
                                 from staging.stg_pos_loyalty_point_transactions group by 1) p
                           using (member_id)
                           where coalesce(c.lifetime_points_earned,0) <> coalesce(p.n,0))
                        + (select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                           join (select member_id, count(*) as n
                                 from staging.stg_pos_loyalty_point_transactions group by 1) e
                           using (member_id)
                           where coalesce(c.tier_upgrades,0) > e.n)")
DEF_REPORTED=$(grep -oE 'Got [0-9]+ results' "$DEFECT_LOG" | head -1 | grep -oE '[0-9]+')
info "per-check sum=$DEF_GUARD_ROWS  dbt reported=$DEF_REPORTED"
check_eq "1h the guard's row count is fully accounted for by its three checks" \
         "$DEF_REPORTED" "$DEF_GUARD_ROWS"

echo
echo "══════ step 2: the FIX — the candidate model over the same inputs"
dbt_run 03-build-fix "$WORK/grocery" run --select mart_loyalty_cohort
check_eq "2a dbt built the candidate model" "0" "$?"
FIX_ROWS=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort")
FIX_SPEND=$(q "select coalesce(sum(total_spend),0) from $PROBE_SCHEMA.mart_loyalty_cohort")
FIX_TIER=$(q "select coalesce(sum(tier_upgrades),0) from $PROBE_SCHEMA.mart_loyalty_cohort")
FIX_PTS=$(q "select coalesce(sum(lifetime_points_earned),0) from $PROBE_SCHEMA.mart_loyalty_cohort")
info "fix model: $FIX_ROWS rows, total_spend = $FIX_SPEND, points = $FIX_PTS, tier_upgrades = $FIX_TIER"

RFM_MON=$(q "select coalesce(sum(monetary),0) from $PROBE_SCHEMA.mart_loyalty_rfm")
info "rfm control: monetary = $RFM_MON"

check "2b the fix keeps one row per member (grain unchanged)" \
  "$([ "$FIX_ROWS" = "$MEMBERS" ] && echo 0 || echo 1)"
check_eq "2c total_spend now reconciles to rfm.monetary exactly" "$RFM_MON" "$FIX_SPEND"
check "2d total_spend is no longer inflated (it moved)" \
  "$([ "$FIX_SPEND" != "$DEFECT_SPEND" ] && echo 0 || echo 1)"
# The magnitude, so the log records the correction and not merely "it changed".
if [ "${DEFECT_SPEND:-0}" != 0 ] && [ "${FIX_SPEND:-0}" != 0 ]; then
  RATIO=$(python3 -c "print(f'{$DEFECT_SPEND / $FIX_SPEND:.1f}')" 2>/dev/null || echo "?")
  info "2e the published total_spend was inflated ${RATIO}x"
  check "2e inflation was material (>= 2x)" \
    "$(python3 -c "print(0 if $DEFECT_SPEND >= 2 * $FIX_SPEND else 1)" 2>/dev/null || echo 1)"
fi
# The pre-fix model published 0 for the COUNT-derived columns on a member with no
# transaction (a count aggregate cannot be NULL) and must not flip to NULL.
# The SUM-derived ones published NULL and must not flip to 0 — see 2h.
NULL_TXNS=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort where total_transactions is null")
NULL_TIER=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort where tier_upgrades is null")
NULL_PTS=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort where lifetime_points_earned is null")
check_eq "2f total_transactions is never NULL (kept 0, the pre-fix value)" "0" "$NULL_TXNS"
check_eq "2g tier_upgrades is never NULL" "0" "$NULL_TIER"
# lifetime_points_earned is the ASYMMETRIC one, and this assertion was wrong until
# t_b3f95161 measured it. The comment above it claimed a count aggregate produced
# it; it is a SUM, so it reads NULL for a member with no point events -- and that
# NULL is the DEPLOYED contract, measured on CT107 before any fix (4,362 NULL,
# 0 zero). Asserting 0 here asserted a contract that was never published, and it
# would have forced the coalesce that silently moves tier_summary's
# avg_lifetime_spend from 81.51 to 0.43 on the bronze tier.
#
# The assertion that matters is the DIRECTION: NULL where the ledger has nothing,
# for exactly the members the ledger has nothing about. A coalesce to 0 flips all
# 4,362 and is caught. Note this is asserted against the ledger, not against a
# count, so it stays true as member populations grow.
PTS_WRONG=$(q_num "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c left join (select member_id, count(*) as events from staging.stg_pos_loyalty_point_transactions group by member_id) e on e.member_id = c.member_id where coalesce(e.events,0) = 0 and c.lifetime_points_earned is not null" "2h points-contract probe")
info "2h lifetime_points_earned NULL for no-event members: $NULL_PTS (pre-fix contract), non-NULL where it should be NULL: $PTS_WRONG"
check_eq "2h lifetime_points_earned stays NULL where the ledger has no events" "0" "$PTS_WRONG"
# total_spend legitimately stays NULL for a no-transaction member: sum() over no
# rows is NULL and it was NULL before the fix too. Asserted so a future "tidy up"
# that coalesces it is caught rather than shipped silently.
NULL_SPEND=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort where total_spend is null and total_transactions = 0")
NO_TXN=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort where total_transactions = 0")
info "2i no-transaction members: $NO_TXN, of which total_spend IS NULL: $NULL_SPEND"
check_eq "2i total_spend keeps its pre-fix NULL for every no-transaction member" \
         "$NO_TXN" "$NULL_SPEND"

dbt_run 04-guard-fix "$WORK/grocery" test --select assert_loyalty_cohort_spend_reconciles
FIX_GUARD_RC=$?
FIX_LOG="$LOG_DIR/04-guard-fix.dbt.log"
info "guard on the fix: rc=$FIX_GUARD_RC"
# The empty-selection trap again, and it is the one that already produced a false
# PASS on the first run of this suite: dbt selected no test node, printed "Nothing to
# do", and exited 0, which assertion 3a read as success.
check "3a dbt actually RAN the guard against the fixed model" \
  "$(dbt_selected "$FIX_LOG" && echo 0 || echo 1)"
check "3b the guard PASSES on the fixed model (rc == 0)" \
  "$([ "$FIX_GUARD_RC" -eq 0 ] && echo 0 || echo 1)"
# dbt logs NO row count for a PASSING test — only the summary line
# "Done. PASS=1 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=1" and "1 of 1 PASS <test>".
# So "found zero rows" is established by the summary counts, not by "Got 0 results".
check "3c dbt counts exactly one test, run, and passed" \
  "$([ "$(count_in 'Done\. PASS=1 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=1' "$FIX_LOG")" -ge 1 ] \
     && [ "$(count_in '1 of 1 PASS assert_loyalty_cohort_spend_reconciles' "$FIX_LOG")" -ge 1 ] \
     && echo 0 || echo 1)"
# ...and each of the three checks must independently return zero rows now.
FIX_SPEND_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                   join $PROBE_SCHEMA.mart_loyalty_rfm r using (member_id)
                   where abs(coalesce(c.total_spend,0) - coalesce(r.monetary,0)) >= 0.01")
FIX_PTS_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                 join (select member_id, sum(points_earned) as n
                       from staging.stg_pos_loyalty_point_transactions group by 1) p
                   using (member_id)
                 where coalesce(c.lifetime_points_earned,0) <> coalesce(p.n,0)")
FIX_TIER_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                  join (select member_id, count(*) as n
                        from staging.stg_pos_loyalty_point_transactions group by 1) e
                  using (member_id)
                  where coalesce(c.tier_upgrades,0) > e.n")
# The contract arm, counted the same way. This one is a LEFT join so it covers the
# no-events members the two joins above skip entirely -- which is exactly the
# population the contract is about.
FIX_CONTRACT_BAD=$(q "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c
                      left join (select member_id, count(*) as events
                                from staging.stg_pos_loyalty_point_transactions group by 1) e
                        on e.member_id = c.member_id
                      where (c.total_transactions is null)
                         or (c.tier_upgrades is null)
                         or (coalesce(e.events,0) = 0 and c.lifetime_points_earned is not null)")
info "guard rows on the fix, per check: total_spend=$FIX_SPEND_BAD points=$FIX_PTS_BAD tier_upgrades=$FIX_TIER_BAD contract=$FIX_CONTRACT_BAD"
check_eq "3d all of the guard's checks return zero rows on the fix" "0" \
         "$(( ${FIX_SPEND_BAD:-0} + ${FIX_PTS_BAD:-0} + ${FIX_TIER_BAD:-0} + ${FIX_CONTRACT_BAD:-0} ))"

# NEGATIVE CONTROL for the contract arm (t_b3f95161). An assertion that has only
# ever been observed to PASS has not been shown able to FAIL, and this one encodes
# a decision that the other branch made the opposite way -- so a silent typo in it
# would be indistinguishable from a working guard. Simulate the coalesce the other
# branch shipped and prove the arm counts it: 4,362 breaches on CT107.
CONTRACT_CTL=$(q_num "select count(*) from $PROBE_SCHEMA.mart_loyalty_cohort c left join (select member_id, count(*) as events from staging.stg_pos_loyalty_point_transactions group by member_id) e on e.member_id = c.member_id where coalesce(e.events,0) = 0 and coalesce(c.lifetime_points_earned,0) is not null" "3e contract-arm negative control")
info "3e contract-arm negative control (simulated coalesce) -> $CONTRACT_CTL breaches"
check "3e the contract arm DETECTS the coalesce it exists to prevent" \
  "$([ "${CONTRACT_CTL:-0}" -gt 0 ] && echo 0 || echo 1)"
# 3f used to compare this count with NO_TXN ("members with no TRANSACTIONS"),
# which is a DIFFERENT population: a member can have transactions and no ledger
# events. Measured on CT106 2026-12-07 — 1,334 members with no ledger events vs
# 1,330 with no transactions — so the assertion compared two sets and passed only
# where they happened to coincide. Count the arm's real population independently
# (members with no rows in the ledger) and compare against that.
NO_EVENTS=$(q_num "select count(*) from staging.stg_pos_loyalty_members m
                   where not exists (select 1 from staging.stg_pos_loyalty_point_transactions p
                                     where p.member_id = m.member_id)" "3f no-event members")
info "3f no-event members (independent count): ${NO_EVENTS:-?} (no-transaction members: ${NO_TXN:-?})"
check_eq "3f the contract arm is exactly the no-events population" \
         "${NO_EVENTS:-}" "${CONTRACT_CTL:-}"
if [ "$FIX_GUARD_RC" -ne 0 ] || ! dbt_selected "$FIX_LOG"; then
  echo "--- guard output on the fix (this is the failure to read) ---"
  grep -E 'total_spend|lifetime_points|tier_upgrades|Got [0-9]+ results|FAIL|Nothing to do' \
    "$FIX_LOG" | head -20
fi

echo
echo "══════ step 3: nothing deployed was touched"
FP_AFTER=$(q "select (select count(*) from mart.mart_loyalty_cohort) || '/' ||
                  (select count(*) from staging.stg_pos_loyalty_members)")
info "deployed fingerprint after: $FP_AFTER"
check_eq "3g deployed row counts unchanged by the probe" "$FP_BEFORE" "$FP_AFTER"
# Both probe models exist in the probe schema — checked as existence, because
# `select to_regclass(...) is null` is the query for the ABSENCE of a relation and
# using it to assert presence is inverted. (It was; it failed for the right reason.)
check "3h both probe models landed in the probe schema" \
  "$([ -n "$(q "select to_regclass('$PROBE_SCHEMA.mart_loyalty_cohort')")" ] \
     && [ -n "$(q "select to_regclass('$PROBE_SCHEMA.mart_loyalty_rfm')")" ] && echo 0 || echo 1)"

echo
echo "--- cleanup"
cleanup
if [ "$KEEP" = 0 ]; then
  check_eq "cleanup: the scratch schema is gone" "" \
           "$(q "select nspname from pg_namespace where nspname = '$PROBE_SCHEMA'")"
fi

echo
if [ "$FAILS" = 0 ]; then
  echo "LOYALTY FAN-OUT: PASS ($CHECKS assertions)"
else
  echo "LOYALTY FAN-OUT: FAIL ($FAILS of $CHECKS assertions)"
fi
echo "log: $LOG_FILE"
exit $([ "$FAILS" = 0 ] && echo 0 || echo 1)