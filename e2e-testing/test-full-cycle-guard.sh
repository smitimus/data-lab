#!/usr/bin/env bash
# Offline tests for the full-cycle.sh "at-rest" guard and its mart measurement.
#
# Every docker call is answered by the stub below and NO CALL falls through to
# the host's real docker binary: a call with no fixture answers non-zero, the
# same outcome a workstation with no daemon gets. That matters on a ROOT SLOT
# HOST (t_da0c28a0): the real daemon is reachable there, and a fall-through
# would probe — and for `full-cycle.sh --verify` potentially touch — the live
# slot. The stub's two dag_run queries and its superset-setup inspect are
# stubbed, and so are the two EDW measurements that decide what the raw and
# mart layers hold — in EVERY case, the at-rest control included. Each case
# therefore STATES the platform it tests (at rest and loaded, mid-rebuild,
# empty, one stray empty mart, a partial mart set, an unreadable mart schema)
# instead of inheriting whatever EDW the host happens to have. That matters:
# the control used to fall through to the real binary for both measurements, so
# it read whatever the runner's EDW held and, on a host with no stack, refused
# with "no load has succeeded yet" — 4 of 36 assertions red on a clean
# origin/main worktree (t_fdab5032). A canned healthy layer makes the test
# deterministic and keeps a verdict from flipping with ambient data. Measuring
# a REAL EDW is test-mart-probe.sh's job; this file measures the script's
# control flow. No Airflow state is written: the stub is the only thing that
# lies about it.
#
# Slot identity is a fixture too (t_da0c28a0): full-cycle.sh's slot-policy gate
# reads /var/lib/data-lab/slot.json unless SLOT_STATE_FILE names another file.
# On prod/109 that file says role=prod, e2e=false, so every case was refused
# exit 2 before the stubbed cases ran (22 of 75 assertions failed). The cases
# below run against $STUB/slot.json (role=test, e2e=true), with SLOT_E2E /
# SLOT_ROLE / SLOT_NAME cleared and DATALAB pointed at a non-existent path so
# nothing ever reads the host's live tree.
#
# usage: bash test-full-cycle-guard.sh [path/to/full-cycle.sh]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/full-cycle.sh}"
STUB="$HERE/stub"
LOGS="$HERE/logs"
rm -rf "$STUB" "$LOGS"; mkdir -p "$STUB" "$LOGS"

# Fixture slot identity (t_da0c28a0): full-cycle.sh reads
# ${SLOT_STATE_FILE:-/var/lib/data-lab/slot.json}; a root slot host's real file
# refuses every case exit 2. Always use this fixture instead.
SLOT_FIXTURE="$STUB/slot.json"
printf '%s\n' '{"vmid": 0, "name": "fc-guard-fixture", "role": "test", "e2e": true, "ip": "127.0.0.1"}' > "$SLOT_FIXTURE"
DATALAB_FIXTURE="$LOGS/no-stack"

# The mart gate's floor, read out of the script under test rather than copied
# here. It is a LOWER BOUND ("the mart layer is built"), never the model count:
# adding a mart raises what the gate measures, not the bar, so the floor is not
# the thing that goes stale. Reading it keeps this test from having to be edited
# when the bar itself is deliberately moved.
MART_MIN=$(sed -n 's/^MART_RELS_MIN=\([0-9][0-9]*\).*/\1/p' "$SCRIPT" | head -1)
if [ -z "$MART_MIN" ]; then
  echo "FATAL: MART_RELS_MIN not found in $SCRIPT — this test would pin a literal"
  echo "       it cannot derive; the script under test changed shape."
  exit 1
fi

export REAL_CURL="$(command -v -p curl)"
# The stub derives its canned mart counts from the same floor, so a moved bar
# does not silently turn the partially-built-mart cases into "healthy".
export FC_MART_MIN="$MART_MIN"

cat > "$STUB/docker" <<'EOS'
#!/usr/bin/env bash
# FC_TEST_MODE: atrest | inflight | inflight-dbt | seeding | nodb
#             | empty-failed-load | empty-load-ok | empty-no-load
#             | marts-empty-rel | marts-partial | marts-unreadable
#
# The guard asks the Airflow metadata db two different questions; they are told
# apart by the state filter the guard uses — the in-flight query asks for
# ('running','queued'), the "last load" one for ('success','failed'). EVERY mode
# answers the two EDW measurements (raw n_live_tup sum, mart row probe) instead
# of deferring to the host's docker: `atrest` is a LOADED, healthy platform
# (1.18M raw rows, every mart relation populated, last load succeeded) — the only
# state in which the control may reach "at-rest check: ok"; the empty-* modes
# answer an empty raw layer with the last load's outcome varied; and the marts-*
# modes answer the same two measurements differently, to pin the mart verdict
# itself: one stray empty mart relation (marts-empty-rel), a partially built set
# (marts-partial), and a probe that read nothing at all (marts-unreadable). A
# call with NO fixture fails closed (exit 2) instead of reaching the host's
# real docker binary — so the result is identical on a workstation with no
# daemon and on a root slot host where one runs (t_da0c28a0).
MODE="${FC_TEST_MODE:-atrest}"
case "$1" in
  exec)
    case "$*" in
      *dag_run*)
        if [ "$MODE" = "nodb" ]; then
          echo "psql: error: could not connect to server" >&2; exit 2
        fi
        case "$*" in
          *"'success','failed'"*)   # last ended load-dag run
            case "$MODE" in
              empty-failed-load) printf '%s\n' "grocery_ingest_api t7c88f2f9-verify2 failed" ;;
              atrest|empty-load-ok|marts-*)
                                 printf '%s\n' "grocery_ingest_api manual__2026-09-21T04:09:46.161775+00:00 success" ;;
              *)                 printf '%s\n' "" ;;
            esac ;;
          *)                        # in-flight runs
            case "$MODE" in
              inflight)     printf '%s\n' "grocery_complete_pipeline manual_fullcycle_1789958717 running" "" ;;
              inflight-dbt) printf '%s\n' "grocery_dbt scheduled__2026-09-21T00:00:00+00:00 queued" "grocery_dbt_extra some_other_dag running" ;;
              *)            printf '%s\n' "" ;;
            esac ;;
        esac
        exit 0 ;;
      *n_live_tup*)     # raw layer row estimate
        # Every mode states its own raw layer; an unstubbed mode exits 2 rather
        # than falling through to the runner's docker, so a mode added without a
        # fixture shows up as an unreadable measurement (a red case) instead of
        # inheriting whatever EDW the host happens to hold.
        case "$MODE" in
          atrest|marts-*) echo "1180000"; exit 0 ;;
          empty-*)        echo "0";       exit 0 ;;
          *) echo "stub: no raw-layer fixture for FC_TEST_MODE=$MODE" >&2; exit 2 ;;
        esac ;;
      *query_to_xml*)   # mart row probe
        # The counts are derived from the gate's floor ($FC_MART_MIN), not baked
        # in: "one empty relation" has to mean one below the bar whatever the
        # bar is, or these cases stop testing the partially-built state.
        MIN="${FC_MART_MIN:-42}"
        case "$MODE" in
          atrest)          echo "$((MIN + 1))|$((MIN + 1))|(none)"; exit 0 ;;
          empty-*)         echo "0|0|(none)"; exit 0 ;;
          marts-empty-rel) echo "$((MIN + 1))|$MIN|zz_probe_empty_tmp"; exit 0 ;;
          marts-partial)   echo "$((MIN + 1))|$((MIN - 1))|zz_a zz_b"; exit 0 ;;
          marts-unreadable) echo "psql: error: permission denied for schema mart" >&2; exit 2 ;;
          *) echo "stub: no mart-probe fixture for FC_TEST_MODE=$MODE" >&2; exit 2 ;;
        esac ;;
    esac
    echo "stub: no exec fixture for docker $*" >&2
    exit 2 ;;
  inspect)
    if [ "${2:-}" = "superset-setup" ]; then
      case "$MODE" in
        seeding) echo "running"; exit 0 ;;
        *)       echo "exited";  exit 0 ;;
      esac
    fi
    echo "stub: no inspect fixture for docker $*" >&2
    exit 2 ;;
  *)
    echo "stub: no fixture for docker $*" >&2
    exit 2 ;;
esac
EOS
chmod +x "$STUB/docker"
echo "stub installed: $STUB/docker (no fall-through to the host daemon)"

cat > "$STUB/curl" <<'EOS'
#!/usr/bin/env bash
# FC_TEST_MODE: endpoint-ok | endpoint-strict404 | endpoint-tolerant404
#             | marmot-ok | marmot-unhealthy | marmot-login-denied
#             | marmot-default-pw | marmot-plugins-missing
#             | marmot-plugins-loading | marmot-no-schedule
#
# Canned HTTP for the 8c endpoint sweep and the Marmot catalog gate. Every other
# mode execs the REAL curl: the pre-existing cases reach a real localhost on
# purpose and must keep doing so. The stub answers by PORT, so a target pointed
# at a port outside the published set (a wrong port) gets connection-refused 000
# — that is what makes the wrong-port mutant red.
MODE="${FC_TEST_MODE:-atrest}"
case "$MODE" in
  endpoint-*|marmot-*) ;;
  *) exec "${REAL_CURL:-/usr/bin/curl}" "$@" ;;
esac

# The sweep and the catalog gate ask for -w "%{http_code}" and -o <path|/dev/null>:
# write the body to the file (unless /dev/null) and print the code, exactly as
# curl does for those options. A --data-binary @- body is drained so the writer
# side of the pipe sees no SIGPIPE.
out="/dev/null"; url=""; prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then out="$a"; fi
  if [ "$prev" = "--data-binary" ] && [ "$a" = "@-" ]; then cat >/dev/null; fi
  case "$a" in http://*) url="$a" ;; esac
  prev="$a"
done

emit() {  # emit <code> <body>
  if [ "$out" != /dev/null ]; then printf '%s' "$2" > "$out"; fi
  printf '%s' "$1"
  exit 0
}

[ -n "$url" ] || emit 000 ""
port="${url#http://localhost:}"; port="${port%%/*}"
rest="${url#http://localhost:$port}"
[ -n "$rest" ] || rest="/"

case "$port" in
  80|8080|8088|8082|8010|8501|8978|3000|9000|8980) ;;   # the published ports
  *) emit 000 "" ;;                                      # anything else: refused
esac

case "$MODE" in
  endpoint-strict404)
    [ "$port" = 9000 ] && emit 404 ""
    emit 200 "" ;;
  endpoint-tolerant404)
    [ "$port" = 8080 ] && emit 404 ""
    emit 200 "" ;;
esac

# Marmot (:8980) answers by path; every other published port is a plain 200.
if [ "$port" != 8980 ]; then
  emit 200 "ok"
fi

case "$rest" in
  /health)
    case "$MODE" in
      marmot-unhealthy) emit 503 '{"status":"unhealthy"}' ;;
      *)                emit 200 '{"status":"healthy"}' ;;
    esac ;;
  /api/v1/users/login)
    case "$MODE" in
      marmot-login-denied) emit 401 '{"error":"invalid credentials"}' ;;
      marmot-default-pw)   emit 200 '{"access_token": "t","requires_password_change":true}' ;;
      *)                   emit 200 '{"access_token": "t","requires_password_change":false}' ;;
    esac ;;
  /api/v1/plugins)
    case "$MODE" in
      marmot-plugins-loading) emit 200 '{"loading":true,"plugins":[{"id":"postgresql"},{"id":"dbt"},{"id":"airflow"}]}' ;;
      marmot-plugins-missing) emit 200 '{"loading":false,"plugins":[{"id":"postgresql"},{"id":"dbt"}]}' ;;
      *)                      emit 200 '{"loading":false,"plugins":[{"id":"postgresql"},{"id":"dbt"},{"id":"airflow"}]}' ;;
    esac ;;
  /api/v1/ingestion/schedules)
    case "$MODE" in
      marmot-no-schedule)     emit 200 '{"schedules":[{"name":"edw-postgres"},{"name":"dbt-grocery"}]}' ;;
      marmot-no-dbt-schedule) emit 200 '{"schedules":[{"name":"edw-postgres"},{"name":"airflow-dags"}]}' ;;
      *)                      emit 200 '{"schedules":[{"name":"edw-postgres"},{"name":"dbt-grocery"},{"name":"airflow-dags"}]}' ;;
    esac ;;
  *)
    emit 404 '{"error":"Not found"}' ;;
esac
EOS
chmod +x "$STUB/curl"
echo "stub installed: $STUB/curl (real curl = $REAL_CURL)"

FAILS=0
CHECKS=0
RUN_CASES=0
check() {  # check <label> <condition-result>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}

# has <haystack> <needle> -> 0 when the needle is in the text. A here-string, not
# `printf | grep -q`: under `set -o pipefail` grep's early exit kills the writer
# and the pipeline reports 141 for a match (infra pitfall 30) — the same helper
# the two credential guards carry. Measured 3/1500 false negatives on a loaded
# host, which is how this suite went red with `BAD  output contains 'the mart
# probe returned nothing'` over an $out that printed exactly that (t_3229d512).
has() { grep -qF -- "$2" <<< "$1"; }

grep_log() {  # grep_log <logfile> <substring> -> 0 if present
  grep -qF "$2" "$1"
}

run_case() {  # run_case <name> <mode> <want_exit> <expect_substr> <forbid_substr>
  local name=$1 mode=$2 want=$3 expect=$4 forbid=$5 out rc
  RUN_CASES=$((RUN_CASES + 1))
  echo
  echo "=========== case: $name (FC_TEST_MODE=$mode, expecting exit $want)"
  # CONTROL_BATTERY=0: full-cycle's phase 8d runs nine e2e-testing suites that
  # need a LIVE slot (HTTP, the deployed worker, a probe schema on the real EDW).
  # This file measures the script's CONTROL FLOW under a stubbed docker, so those
  # suites are out of scope here — and calling them would make every case depend
  # on whatever stack the host happens to have (t_bfa91143).
  # The cases below assert a non-zero exit for the refusal shapes; capture the
  # status in an `if`, because an assignment would adopt it and abort the run
  # under an inherited `set -e` (GitHub's `run:` shell) before `rc` is read.
  # fixture slot identity + a no-stack DATALAB: the host's /var/lib/data-lab/slot.json
  # (prod: role=prod e2e=false) would refuse every case exit 2, and the host's
  # /opt/data-lab tree must never be read or exercised (t_da0c28a0).
  if out=$(FC_TEST_MODE="$mode" CONTROL_BATTERY=0 PATH="$STUB:$PATH" LOG_DIR="$LOGS/$name" \
        SLOT_STATE_FILE="$SLOT_FIXTURE" SLOT_E2E= SLOT_ROLE= SLOT_NAME= \
        DATALAB="$DATALAB_FIXTURE" \
        timeout 900 bash "$SCRIPT" --verify 2>&1); then
    rc=0
  else
    rc=$?
  fi
  echo "$out" | grep -vE '^\s*$' | tail -30 | sed 's/^/    | /'
  echo "  --- exit=$rc"
  # The want-test is a VERDICT, not control flow: as a bare command a false `[`
  # aborts the run under an inherited `set -e` before `check` can count it.
  rc_ok=1
  if [ "$want" = "not3" ]; then
    [ "$rc" != 3 ] && rc_ok=0 || true
  else
    [ "$rc" = "$want" ] && rc_ok=0 || true
  fi
  check "exit code = $want" "$rc_ok"
  # The two text verdicts are CONDITIONS, not bare commands: a false result must
  # be counted by `check`, and as a bare command it would abort the run under an
  # inherited `set -e` before `check` saw it (the same class the wave-2 fix
  # treated). `has` is the pipe-free form — with `printf … | grep -q` a match
  # could still report 141 and turn a passing case red (t_3229d512).
  if [ -n "$expect" ]; then
    if has "$out" "$expect"; then check "output contains '$expect'" 0
    else check "output contains '$expect'" 1; fi
  fi
  if [ -n "$forbid" ]; then
    if has "$out" "$forbid"; then check "output must NOT contain '$forbid'" 1
    else check "output must NOT contain '$forbid'" 0; fi
  fi
}

# 1. the reported incident: umbrella pipeline still running -> refuse, no FAILs
run_case "pipeline-in-flight" inflight 3 "pipeline in flight — cannot verify" "FAIL"
# 2. a bare dbt run in flight counts too, and an unrelated dag_id must not match
run_case "dbt-in-flight" inflight-dbt 3 "grocery_dbt scheduled__2026-09-21T00:00:00+00:00 queued" "grocery_dbt_extra"
# 3. superset re-seed still writing slices
run_case "superset-seed-in-flight" seeding 3 "superset re-seed in flight — cannot verify" "FAIL"
# 4. state store unreadable -> unknown is not "at rest"
run_case "state-unknown" nodb 3 "pipeline status unknown — cannot verify" "FAIL"
# 5. control: at rest -> guard steps aside and the real gates run (any verdict
#    but 3). The platform is a canned LOADED one (FC_TEST_MODE=atrest: 1.18M raw
#    rows, every mart relation populated, last load succeeded), so the case
#    states the platform it claims instead of reading the runner's EDW — on a
#    host with no stack that read as "no load has succeeded yet" and refused.
#    The real gates still run after the guard, hence "any verdict but 3".
run_case "at-rest-control" atrest not3 "at-rest check: ok" "REFUSED"

# 5b. the mart gate must measure rows, not pg_stat estimates (CTAS-built marts
#     report n_live_tup=0 forever, which produced the bogus "0 populated marts")
#
#     This used to assert the literal "42 marts populated (42/42 …)" and went
#     red the moment a mart was added: full-cycle.sh measures the mart layer and
#     prints whatever it finds, so the total is a property of the platform (here:
#     of the fixture), not a constant. The regression this guards is the
#     stats-based bogus "only 0 populated marts" verdict — not the count. So
#     assert the SHAPE of the verdict instead: a real row measurement whose
#     numerator is at least the gate's floor and whose denominator is at least
#     that many relations, read with the SAME probe full-cycle.sh uses so the two
#     cannot disagree about what the mart layer holds. Any mart count satisfies
#     this; a mart added later needs no edit here.
mart_relations() {  # -> "<total>|<populated>" from the case's EDW, "" when unreadable
  # The SHIPPED probe, extracted from the script under test and called here —
  # the same idiom test-mart-probe.sh uses — so the independent check measures
  # with the very query full-cycle.sh measured with and the two cannot drift
  # apart. The caller runs it under the SAME stub and mode the control case ran
  # under (FC_TEST_MODE=atrest), so it reads the same canned EDW the gate read:
  # fixture in, fixture out, and any disagreement is the gate's parsing, not a
  # difference between two machines. Prints the two counts only; the
  # empty-relation names are not needed.
  local out
  out=$(marts_populated 2>/dev/null | tr -d '\r' | head -1)
  [ -n "$out" ] || return 0
  printf '%s|%s' "${out%%|*}" "$(printf '%s' "$out" | cut -d'|' -f2)"
}

# pull marts_populated() out of the script under test, once
PROBE_BODY=$(sed -n '/^marts_populated() {/,/^}/p' "$SCRIPT")
if [ -z "$PROBE_BODY" ]; then
  echo "FATAL: marts_populated() not found in $SCRIPT — the independent"
  echo "       cross-check cannot be built from the shipped bytes."
  exit 1
fi
eval "$PROBE_BODY"
type marts_populated >/dev/null 2>&1 || {
  echo "FATAL: extracted marts_populated() is not callable; refusing to guess."
  exit 1
}

CTRL_LOG=$(ls -t "$LOGS"/at-rest-control/full-cycle-*.log 2>/dev/null | head -1)
if [ -n "$CTRL_LOG" ]; then
  echo
  echo "=========== mart-gate measurement (log: $CTRL_LOG)"
  # Same measurement the gate made, reconstructed from the log: "<pop>/<total>".
  # A change in the gate's PASS wording fails this check loudly rather than
  # silently — the control's whole point is that the at-rest path reached the
  # mart gate and measured, so "no verdict found" must not read as "fine".
  CTRL_MEASURE=$(grep -oE "$MART_MIN marts populated \(([0-9]+)/([0-9]+) mart relations hold rows" \
                 "$CTRL_LOG" | head -1 | grep -oE '\(([0-9]+)/([0-9]+)' | tr -d '(' )
  if [ -z "$CTRL_MEASURE" ]; then
    check "the mart gate reported a populated-marts verdict at all" 1
  else
    CTRL_POP="${CTRL_MEASURE%%/*}"
    CTRL_TOTAL="${CTRL_MEASURE##*/}"
    echo "  verdict: $CTRL_POP/$CTRL_TOTAL populated, gate floor $MART_MIN"
    # The numerator is a REAL row count, not a pg_stat estimate that happens to
    # be zero, and it clears the bar the gate itself applies.
    check "the mart gate's populated count is a real measurement (>= $MART_MIN)" \
          "$([ "$CTRL_POP" -ge "$MART_MIN" ] && echo 0 || echo 1)"
    # And it is not invented: the SHIPPED probe, extracted above and called here
    # independently under the same fixture, must agree with the counts the gate
    # reported. (A healthy layer has pop == total, so this file pins a swapped
    # numerator/denominator in marts-one-empty-relation (43/44) and
    # marts-partial-set (41/43) instead, where the two differ.)
    LIVE=$(FC_TEST_MODE=atrest PATH="$STUB:$PATH" mart_relations)
    if [ -z "$LIVE" ]; then
      check "the shipped mart probe answers for the at-rest fixture (probe returned nothing)" 1
    else
      echo "  probe (FC_TEST_MODE=atrest): $LIVE (total|populated)"
      LIVE_TOTAL=$(printf '%s' "$LIVE" | cut -d'|' -f1)
      LIVE_POP=$(printf '%s' "$LIVE" | cut -d'|' -f2)
      check "the verdict's numerator matches the shipped mart probe ($LIVE_POP)" \
            "$([ "$LIVE_POP" = "$CTRL_POP" ] && echo 0 || echo 1)"
      check "the verdict's denominator matches the shipped mart probe ($LIVE_TOTAL)" \
            "$([ "$LIVE_TOTAL" = "$CTRL_TOTAL" ] && echo 0 || echo 1)"
      # The relation count cannot fall below the populated count, and a HEALTHY
      # layer has none of them empty: the verdict must carry no "empty:" names.
      # This is the sensitivity the hardcoded 42/42 had for free — a stray empty
      # relation used to break the exact-string match, and must still be visible
      # to this test (the gate PASSes it as long as the floor is cleared; the
      # finding belongs to whoever runs the gate, not to this assertion).
      check "the denominator counts at least as many relations as are populated" \
            "$([ "$CTRL_TOTAL" -ge "$CTRL_POP" ] && echo 0 || echo 1)"
      if grep_log "$CTRL_LOG" "mart relations hold rows; empty:"; then
        check "a populated verdict names no empty relation" 1
      else check "a populated verdict names no empty relation" 0; fi
    fi
  fi
  if grep_log "$CTRL_LOG" "only 0 populated marts"; then check "no stats-based 0-mart verdict" 1
  else check "no stats-based 0-mart verdict" 0; fi
else
  check "control log present" 1
fi

# 6. the recovery window this gate could not see (t_77ac6468): the raw layer was
#    dropped by the documented repair and the rebuild has not started, so the
#    last load ended `failed`. Empty layer + a load that did not succeed is
#    "recovering" -> refuse; never a FAIL list about the rows that are missing
#    because the platform is mid-reload.
run_case "empty-raw-last-load-failed" empty-failed-load 3 \
  "raw layer mid-rebuild / last load did not succeed — cannot verify" "FAIL"
# 7. control for case 6: the same empty layer behind a SUCCESSFUL load is a real
#    data finding (the raw layer went missing after it was loaded) -> FAIL, and
#    the gate must not blanket-refuse whenever a layer is empty.
run_case "empty-raw-last-load-succeeded" empty-load-ok not3 "raw empty-ish (0)" "REFUSED"
# 8. no load has ever ended (fresh wipe, pipeline not triggered yet): nothing has
#    loaded this platform, so there is no data verdict to give
run_case "empty-raw-no-load-ever" empty-no-load 3 \
  "no load has succeeded yet — cannot verify" "FAIL"

# 6b. a refusal has to be actionable: it prints the repair (the recovery
#     procedure's step 3), not just the symptom
REC_LOG=$(ls -t "$LOGS"/empty-raw-last-load-failed/full-cycle-*.log 2>/dev/null | head -1)
if [ -n "$REC_LOG" ]; then
  grep_log "$REC_LOG" "airflow dags trigger grocery_complete_pipeline"
  check "recovery refusal prints the re-run command" $?
else
  check "recovery case log present" 1
fi

# 7b. the mart FAIL has to say WHICH state it saw. With the probe answering
#     "0|0|(none)" there are no mart relations at all — a missing mart layer, not
#     a partially built one — and it must not print the unmeasurable "0 of 0"
#     line the probe defect produced (t_0675c2ca).
SEVEN_LOG=$(ls -t "$LOGS"/empty-raw-last-load-succeeded/full-cycle-*.log 2>/dev/null | head -1)
if [ -n "$SEVEN_LOG" ]; then
  grep_log "$SEVEN_LOG" "no mart relations exist at all"
  check "an empty mart schema is reported as a missing mart layer" $?
  if grep_log "$SEVEN_LOG" "0 of 0 populated marts"; then check "no unmeasurable '0 of 0' mart verdict" 1
  else check "no unmeasurable '0 of 0' mart verdict" 0; fi
else
  check "empty-load-ok log present" 1
fi

# 9. a stray EMPTY mart relation must be a NAMED finding, not a dead probe
#    (t_0675c2ca). The probe used to hand query_to_xml's document to xpath():
#    an empty relation answers the empty string, xpath() raises on it,
#    `2>/dev/null` hid that, and the whole measurement collapsed to
#    "0 of 0 populated marts (empty: unknown)" — one empty relation read as
#    "the mart schema does not exist".
run_case "marts-one-empty-relation" marts-empty-rel not3 \
  "$MART_MIN marts populated ($MART_MIN/$((MART_MIN + 1)) mart relations hold rows; empty: zz_probe_empty_tmp)" ""
# 10. a partially built mart set names the empty relations in the FAIL
run_case "marts-partial-set" marts-partial not3 \
  "only $((MART_MIN - 1)) of $((MART_MIN + 1)) populated marts (empty: zz_a zz_b)" ""
# 11. a probe that could not read the schema must not be reported as "no mart
#     relations exist" (or as a count): nothing was measured
run_case "marts-probe-unreadable" marts-unreadable not3 \
  "the mart probe returned nothing" "no mart relations exist at all"

# =========================================================================
# 8c endpoint sweep + Marmot catalog gate (DEF-06, t_15900a17)
#
# The sweep used to check 5 of the 10 supported web surfaces and the catalog had
# no live check at all. Both are now GATES in full-cycle.sh phase 8c, and the
# shipped functions (`endpoint_sweep()`, `marmot_catalog_gate()`) are EXTRACTED
# from the script under test and driven here against a canned-HTTP stub.
# Proved both ways: all ten healthy -> 11 PASS lines and rc 0; a wrong port (a
# throwaway copy with 9000 -> 9009) -> FAIL naming the surface and rc 1; a 404
# on a strict entry red, on a tolerant one green; the catalog ready green and
# each bootstrap failure (unhealthy / login denied / password still default /
# plugins loading or missing / schedule absent / wrong port / no credential)
# red. Offline: no docker, no network, no slot.
# =========================================================================
echo
echo "=========== 8c: endpoint sweep + marmot catalog gate (DEF-06)"
EP_DATALAB="$LOGS/endpoint-fixture"
EP_LOG="$LOGS/endpoint-log"
rm -rf "$EP_DATALAB" "$EP_LOG"
mkdir -p "$EP_DATALAB/marmot" "$EP_DATALAB/airflow/dbt/grocery/target" "$EP_LOG"
printf '%s=%s\n' MARMOT_ADMIN_PASSWORD fixture-pw > "$EP_DATALAB/global.env"
printf '%s=%s\n' MARMOT_PORT 8980 > "$EP_DATALAB/marmot/.env"
EP_MANIFEST="$EP_DATALAB/airflow/dbt/grocery/target/manifest.json"

run_extracted() {  # run_extracted <script> <mode> <fn> -> OUT, FN_RC, FN_FAILED
  local s=$1 mode=$2 fn=$3 out decl epfn marfn
  decl=$(sed -n '/^ENDPOINT_TARGETS=(/,/^)/p' "$s")
  epfn=$(sed -n '/^endpoint_sweep() {/,/^}/p' "$s")
  marfn=$(sed -n '/^marmot_catalog_gate() {/,/^}/p' "$s")
  if [ -z "$decl" ] || [ -z "$epfn" ] || [ -z "$marfn" ]; then
    OUT=""; FN_RC=99; FN_FAILED=""
    return
  fi
  out=$(
    export FC_TEST_MODE="$mode" DATALAB="$EP_DATALAB" LOG_DIR="$EP_LOG" PATH="$STUB:$PATH"
    unset MARMOT_PORT
    FAILED=""
    pass() { echo "PASS  $*"; }
    fail() { echo "FAIL  $*"; FAILED="$FAILED $1"; }
    eval "$decl"
    eval "$epfn"
    eval "$marfn"
    "$fn"
    rc=$?
    echo "FN_RC=$rc"
    echo "FN_FAILED=[${FAILED# }]"
  ) 2>&1
  OUT="$out"
  FN_RC=$(sed -n 's/^FN_RC=\([0-9]*\)$/\1/p' <<< "$out" | tail -1)
  FN_FAILED=$(sed -n 's/^FN_FAILED=\[\(.*\)\]$/\1/p' <<< "$out" | tail -1)
}

ep_case() {  # ep_case <label> <script> <mode> <fn> <want_rc> <must> [<forbid>]
  local label=$1 s=$2 mode=$3 fn=$4 want=$5 must=$6 forbid=${7:-}
  RUN_CASES=$((RUN_CASES + 1))
  run_extracted "$s" "$mode" "$fn"
  echo
  echo "=========== endpoint case: $label (mode=$mode, fn=$fn)"
  printf '%s\n' "$OUT" | grep -vE '^[[:space:]]*$' | tail -8 | sed 's/^/    | /'
  echo "  --- FN_RC=$FN_RC FAILED=[$FN_FAILED]"
  if [ "$FN_RC" = "$want" ]; then check "$label: $fn rc=$want" 0
  else check "$label: $fn rc=$want (got $FN_RC)" 1; fi
  if has "$OUT" "$must"; then check "$label: output contains '$must'" 0
  else check "$label: output contains '$must'" 1; fi
  if [ -n "$forbid" ]; then
    if has "$OUT" "$forbid"; then check "$label: output must NOT contain '$forbid'" 1
    else check "$label: output must NOT contain '$forbid'" 0; fi
  fi
}

# 1. control: every supported surface answers -> one PASS per surface + aggregate
ep_case "endpoints all ten healthy" "$SCRIPT" endpoint-ok endpoint_sweep 0 \
  "PASS  supported web surfaces (10/10 endpoints answered)" "FAIL "
N_PASS=$(grep -c '^PASS  ' <<< "$OUT" || true)
[ "$N_PASS" = 11 ] && check "endpoint sweep prints 10 surface PASS lines + the aggregate (got $N_PASS)" 0 \
  || check "endpoint sweep prints 10 surface PASS lines + the aggregate (got $N_PASS)" 1
for line in "PASS  homepage (200)" "PASS  cloudbeaver (200)" "PASS  dockhand (200)" \
            "PASS  objectstore (200)" "PASS  marmot (200)"; do
  if has "$OUT" "$line"; then check "endpoint sweep: $line" 0
  else check "endpoint sweep: $line" 1; fi
done

# 2. a wrong port must turn the gate red: a throwaway copy with the objectstore
#    target moved to :9009 (the stub refuses any port outside the published set)
EP_MUTANT="$LOGS/full-cycle-wrongport.sh"
sed 's|9000/health|9009/health|' "$SCRIPT" > "$EP_MUTANT"
ep_case "endpoint wrong port turns red" "$EP_MUTANT" endpoint-ok endpoint_sweep 1 \
  "FAIL  objectstore (000)" "PASS  supported web surfaces"
if has "$FN_FAILED" objectstore; then check "wrong port appends objectstore to FAILED" 0
else check "wrong port appends objectstore to FAILED (got [$FN_FAILED])" 1; fi

# 3. strict vs tolerant 404: a 404 on a health path is a broken route for the
#    new entries, while the original five keep the semantics they shipped with
ep_case "strict 404 turns red" "$SCRIPT" endpoint-strict404 endpoint_sweep 1 \
  "FAIL  objectstore (404)" "PASS  supported web surfaces"
ep_case "tolerant 404 still passes" "$SCRIPT" endpoint-tolerant404 endpoint_sweep 0 \
  "PASS  airflow (404)" "FAIL  airflow"

# 4. the Marmot catalog gate: ready green, each bootstrap failure red
printf '{}\n' > "$EP_MANIFEST"
ep_case "marmot catalog ready" "$SCRIPT" marmot-ok marmot_catalog_gate 0 \
  "PASS  marmot catalog ready (health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)"
ep_case "marmot catalog unhealthy" "$SCRIPT" marmot-unhealthy marmot_catalog_gate 1 \
  "FAIL  marmot catalog readiness (/health 503, status=unhealthy)"
ep_case "marmot admin login denied" "$SCRIPT" marmot-login-denied marmot_catalog_gate 1 \
  "FAIL  marmot catalog bootstrap"
ep_case "marmot password still default" "$SCRIPT" marmot-default-pw marmot_catalog_gate 1 \
  "FAIL  marmot catalog bootstrap"
ep_case "marmot plugins missing airflow" "$SCRIPT" marmot-plugins-missing marmot_catalog_gate 1 \
  "FAIL  marmot catalog plugin loader (HTTP 200, missing:airflow)"
ep_case "marmot plugins still loading" "$SCRIPT" marmot-plugins-loading marmot_catalog_gate 1 \
  "FAIL  marmot catalog plugin loader (HTTP 200, loading)"
ep_case "marmot schedule missing" "$SCRIPT" marmot-no-schedule marmot_catalog_gate 1 \
  "FAIL  marmot catalog schedules (HTTP 200, missing:"

# 4b. bootstrap.py skips dbt-grocery until the dbt target manifest exists, so
#     the gate requires it only when the manifest is on the host (both ways)
rm -f "$EP_MANIFEST"
ep_case "marmot ready without dbt manifest" "$SCRIPT" marmot-no-dbt-schedule marmot_catalog_gate 0 \
  "PASS  marmot catalog ready"
printf '{}\n' > "$EP_MANIFEST"
ep_case "marmot dbt schedule required with manifest" "$SCRIPT" marmot-no-dbt-schedule marmot_catalog_gate 1 \
  "FAIL  marmot catalog schedules (HTTP 200, missing: dbt-grocery"

# 4c. a wrong catalog port read from the slot's own marmot/.env is red
printf '%s=%s\n' MARMOT_PORT 18980 > "$EP_DATALAB/marmot/.env"
ep_case "marmot wrong port in .env turns red" "$SCRIPT" marmot-ok marmot_catalog_gate 1 \
  "FAIL  marmot catalog readiness (/health 000, status=unreadable)"
printf '%s=%s\n' MARMOT_PORT 8980 > "$EP_DATALAB/marmot/.env"

# 4d. no credential in global.env -> refusal, never a silent pass
mv "$EP_DATALAB/global.env" "$EP_DATALAB/global.env.off"
ep_case "marmot missing credential fails" "$SCRIPT" marmot-ok marmot_catalog_gate 1 \
  "no MARMOT_ADMIN_PASSWORD in"
mv "$EP_DATALAB/global.env.off" "$EP_DATALAB/global.env"

echo
if [ "$FAILS" = 0 ]; then echo "GUARD TESTS: PASS ($RUN_CASES cases, $CHECKS assertions)"; exit 0
else echo "GUARD TESTS: FAIL ($FAILS of $CHECKS assertions)"; exit 1; fi
