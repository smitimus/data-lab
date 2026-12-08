#!/usr/bin/env bash
# Offline tests for repair-timeclock-break-pairs.sh (t_fa8cad04).
#
# Every docker call the recovery makes is stubbed, so no stack has to be running
# and nothing on a real slot is touched: the SOURCE/EDW psql calls are answered
# from fixtures keyed by the SQL the script sends (the stub records every
# invocation and every stdin body into $RTB_TEST_CALLS), the DAG trigger is
# recorded rather than run, and the run-state poll is answered "success".
#
# What it pins:
#   * report-only writes nothing — in particular it never sends an INSERT;
#   * --re-read without --apply is refused (exit 2) — re-reading an unrepaired
#     source re-ingests the defect, which is the whole trap this script closes;
#   * a malformed --date is refused (exit 2), and a valid one narrows the window;
#   * --apply sends exactly one INSERT, at break_start + 30 minutes, carrying the
#     recovery note;
#   * --re-read triggers the DAG with the day window built in the SOURCE's own
#     timezone, as an ISO 8601 bound carrying an offset (a naive bound is read in
#     the container's TimeZone and can shift off the day it names);
#   * a clean slot reports zero offenders and says nothing is owed.
#
# usage: bash test-repair-timeclock-break-pairs.sh [path/to/repair-timeclock-break-pairs.sh]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/repair-timeclock-break-pairs.sh}"
# A stub dir inside the tree, not mktemp: the same shape test-full-cycle-guard.sh
# uses, so the docker the script is exercised against is a known path.
STUB_DIR="$HERE/stub-repair-timeclock"
CALLS="$STUB_DIR/calls.log"
rm -rf "$STUB_DIR"
mkdir -p "$STUB_DIR"
trap 'rm -rf "$STUB_DIR"' EXIT

FAILS=0
CHECKS=0
LAST_OUT=""
check() {    # check <label> <result: 0 = ok>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() { # check_eq <label> <got> <want>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then echo "  ok   $1"; else echo "  BAD  $1 (got '$2', want '$3')"; FAILS=$((FAILS + 1)); fi
}
contains() { # contains <label> <needle>
  case "$LAST_OUT" in
    *"$2"*) check "$1" 0 ;;
    *)      check "$1 (missing: $2)" 1 ;;
  esac
}
mentions() { # mentions <label> <needle>  (over the recorded docker traffic)
  check "$1" "$(grep -qF "$2" "$CALLS" && echo 0 || echo 1)"
}
inserts() {  # how many INSERTs the script sent
  grep -c 'insert into timeclock.events' "$CALLS" 2>/dev/null || true
}

cat > "$STUB_DIR/docker" <<'EOS'
#!/usr/bin/env bash
# RTB_TEST_MODE: unpaired (default) | clean
# Every invocation, and every stdin body, lands in $RTB_TEST_CALLS.
MODE="${RTB_TEST_MODE:-unpaired}"
CALLS="${RTB_TEST_CALLS:?}"
printf 'docker %s\n' "$*" >> "$CALLS"

case "$1" in
  ps)
    # Deliberately SLOW, one write per name. `docker ps | grep -qx` is unsound
    # under `set -o pipefail`: grep -q exits on its match, the writer takes
    # SIGPIPE (141) on the rest of its output, and the pipeline reads as "not
    # running" — measured 348/1500 and 467/1500 false negatives on a loaded host
    # (t_3229d512). Writing the names in separate writes with a gap makes that
    # window DETERMINISTIC, so the pipeline shape the script must not use fails
    # here every time instead of flaking on CI under load.
    printf '%s\n' verisim-grocery; sleep 0.02
    printf '%s\n' postgres; sleep 0.02
    printf '%s\n' airflow-scheduler; sleep 0.02
    printf '%s\n' airflow-worker
    exit 0 ;;
  exec)
    shift
    [ "${1:-}" = "-i" ] && shift
    shift            # container name
    cmd="${1:-}"; shift
    case "$cmd" in
      psql)
        # A literal SQL argument means it travels in the args (the dag_run poll);
        # otherwise the body arrives on stdin and must be read before answering.
        # `case`, not `printf … | grep -q`: that shape is the same pipefail/
        # SIGPIPE trap as `ps` above, and a false negative here would fall
        # through to reading STDIN and answer the poll with the wrong fixture.
        case "$*" in
          *dag_run*) printf 'success\n'; exit 0 ;;
        esac
        sql="$(cat)"
        printf -- '-- stdin --\n%s\n' "$sql" >> "$CALLS"
        case "$sql" in
          *'insert into timeclock.events'*)
            if [ "$MODE" = clean ]; then printf 'INSERT 0 0\n'; else printf 'INSERT 0 2\n'; fi
            exit 0 ;;
          *'select count(*) from per_day'*)
            if [ "$MODE" = clean ]; then printf '0\n'; else printf '2\n'; fi
            exit 0 ;;
          *'to_jsonb'*)
            printf '"2026-09-21T00:00:00-04:00 2026-09-21T23:59:59-04:00"\n'
            exit 0 ;;
          *'coalesce(min(day)'*)
            printf '2026-09-21 2026-09-21\n'
            exit 0 ;;
          *)
            printf ' employee_id | event_date | clock_ins | clock_outs | break_starts | break_ends\n'
            printf -- '-------------+------------+-----------+------------+--------------+------------\n'
            if [ "$MODE" = clean ]; then
              printf ' (0 rows)\n'
            else
              printf ' E1          | 2026-09-21 |         1 |          1 |            1 |          0\n'
              printf ' (1 row)\n'
            fi
            exit 0 ;;
        esac ;;
      airflow)
        case "$*" in
          *'dags trigger'*) printf 'manual__repair_timeclock_TEST queued\n'; exit 0 ;;
        esac
        exit 0 ;;
      sh)
        printf 'timeclock_events] param window: 2026-09-21T00:00:00-04:00 -> 2026-09-21T23:59:59-04:00\n'
        printf 'timeclock_events] reconciliation ok - 246 distinct rows landed vs 246 advertised\n'
        exit 0 ;;
    esac ;;
esac
exit 0
EOS
chmod +x "$STUB_DIR/docker"
export PATH="$STUB_DIR:$PATH"
export RTB_TEST_CALLS="$CALLS"
export WAIT_TICKS=1   # the stubbed poll answers on its first tick
DOCKER_UNDER_TEST="$(command -v docker)"

run() { # run <mode> <args...>
  mode="$1"; shift
  : > "$CALLS"
  # The script exits non-zero for several cases below (and is run for its
  # output, never its rc here); an assignment would adopt that status and abort
  # the run under an inherited `set -e`.
  LAST_OUT=$(RTB_TEST_MODE="$mode" bash "$SCRIPT" "$@" 2>&1) || true
  echo "$LAST_OUT" | sed 's/^/      /'
}
exit_code() { # exit_code <args...>
  # the unpaired run is EXPECTED to exit non-zero: capture it, don't inherit it
  if RTB_TEST_MODE=unpaired bash "$SCRIPT" "$@" >/dev/null 2>&1; then
    echo 0
  else
    echo $?
  fi
}

echo "=== repair-timeclock-break-pairs.sh (offline)"
echo "script: $SCRIPT"
echo "docker: $DOCKER_UNDER_TEST (stubbed)"
check_eq "the docker under test is the stub" "$DOCKER_UNDER_TEST" "$STUB_DIR/docker"
echo

echo "-- report only, slot unpaired: names the offenders, writes nothing"
run unpaired
contains "names the offenders"              "E1          | 2026-09-21"
contains "says nothing was written"         "report only"
contains "says what --apply would close"    "--apply would close 2 employee-day(s)"
contains "points at the cursor trap"        "can never reach a back-dated repair"
check_eq "no INSERT was sent" "$(inserts)" "0"
echo

echo "-- guard rails"
run unpaired --help
contains "prints the usage on --help"        "--apply"
check_eq "--help exits 0" "$(exit_code --help)" "0"
run unpaired --re-read
contains "refuses --re-read without --apply" "refusing --re-read without --apply"
check_eq "--re-read without --apply exits 2" "$(exit_code --re-read)" "2"
run unpaired --apply --date 2026-9-21
contains "refuses a malformed --date"        "--date wants YYYY-MM-DD"
check_eq "malformed --date exits 2" "$(exit_code --apply --date 2026-9-21)" "2"
echo

echo "-- apply, slot unpaired: one INSERT, at break_start + 30 minutes"
run unpaired --apply
contains "reports the count it closes"      "closing 2 employee-day(s)"
contains "the INSERT landed"                "INSERT 0 2"
check_eq "exactly one INSERT was sent" "$(inserts)" "1"
mentions "the INSERT adds 30 minutes"       "interval '30 minutes'"
mentions "the INSERT names the recovery"    "break_end for an unpaired break_start"
case "$LAST_OUT" in
  *"re-read: grocery_ingest_api"*) check "does not claim to have re-read" 1 ;;
  *)                               check "does not claim to have re-read" 0 ;;
esac
echo

echo "-- apply + re-read on one day: window from the source's own timezone"
run unpaired --apply --re-read --date 2026-09-21
mentions "the run was triggered"            "dags trigger"
mentions "start bound carries the offset"   '"start_dt": "2026-09-21T00:00:00-04:00"'
mentions "end bound carries the offset"     '"end_dt": "2026-09-21T23:59:59-04:00"'
contains "prints the timeclock task window" "param window: 2026-09-21"
contains "prints the run state"             "run state: success"
echo

echo "-- clean slot: nothing owed, nothing sent"
run clean
contains "no offenders"                     "(0 rows)"
contains "closes nothing"                   "--apply would close 0 employee-day(s)"
check_eq "no INSERT was sent" "$(inserts)" "0"

echo
if [ "$FAILS" = 0 ]; then
  echo "PASS ($CHECKS checks)"
  exit 0
fi
echo "FAIL ($FAILS of $CHECKS checks)"
exit 1
