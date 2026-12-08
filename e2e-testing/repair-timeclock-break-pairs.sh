#!/usr/bin/env bash
# Recover an unpaired timeclock break on a live slot: close the break in the
# Verisim SOURCE, then re-read that day into the EDW.
#
# Why this exists (t_fa8cad04, following t_a24cfbc6). The pre-ca5bafa generator
# wrote a `break_start` in hour 17/18 and only closed it in the next break hour;
# hour 18 is the last such hour, so on the backfill's partial seed day every
# 18:xx break_start stayed open. The generator is fixed, but the rows it already
# wrote are still on disk — and data-lab's `assert_timeclock_pairs` is a hard
# (severity=error) invariant, so the whole pipeline stays red until they are
# repaired.
#
# The trap this script exists to close: the EDW's cursor for this table is
# `event_dt` (see TABLE_CONFIGS in airflow/dags/grocery_ingest_api.py), so a
# break_end back-dated to the day of the defect sits BELOW the raw table's
# watermark. Every later incremental run starts at MAX(event_dt) and can never
# reach it; worse, re-reading that day from an unrepaired source re-ingests the
# defect verbatim (the ingest upserts, it never deletes). So the repair has two
# halves and neither is optional:
#
#   1. close the open break in the SOURCE (measured on test 107 for 2026-09-21:
#      12 employee-days, break_start 24 / break_end 12, all at 18:00-18:53,
#      identical in source and EDW);
#   2. re-read that day into the EDW with an explicit window — what the DAG's
#      documented params are for:
#        airflow dags trigger grocery_ingest_api \
#          -c '{"start_dt": "...T00:00:00-04:00", "end_dt": "...T23:59:59-04:00"}'
#
# A break_end is reconstructible — the fixed generator writes the pair 30 minutes
# apart (BREAK_LENGTH_MINUTES in verisim grocery/generator/models/timeclock.py) —
# so half 1 is deterministic, and the note on each recovered row says where it
# came from. Clock punches are NOT: nothing in the row says when the missing
# clock_out happened, so an unpaired clock punch is reported and left alone.
#
# Two notes from verisim t_ca6642e0 (the realtime-shape fix, after ca5bafa), both
# consistent with this tool:
#   * the realtime path now writes a break's two halves in different ticks,
#     30 minutes apart, and re-derives the closing half from its plan — so an open
#     break on the CURRENT day is routine, which is why the default day predicate
#     here is the test's own (`event_date < current_date`);
#   * past days stay complete (the model never rewrites a day it did not write),
#     and the 30-minute spacing this repair assumes is unchanged.
#
# usage: bash repair-timeclock-break-pairs.sh [--apply] [--re-read] [--date YYYY-MM-DD]
#   (default)  report only — names every unpaired (employee, day) pair in the
#              SOURCE and the same pairs in the EDW, and changes nothing
#   --apply    close the open breaks (idempotent: a closed pair is left alone)
#   --re-read  re-read the day(s) into the EDW through the DAG's window params
#              and wait for the run; prints the timeclock task's window and
#              reconciliation lines, then re-reports the EDW
#   --date D   narrow everything to one day (YYYY-MM-DD) instead of "every day
#              before today". The hard test excludes today because an open punch
#              on the current day is legitimate; so does this default.
#
# Runs ON the slot (docker exec, like the rest of e2e-testing): no ssh, no creds.
set -uo pipefail

EDW_CONTAINER=${EDW_CONTAINER:-postgres}
EDW_USER=${EDW_USER:-postgres}
EDW_DB=${EDW_DB:-grocery}
SRC_CONTAINER=${SRC_CONTAINER:-verisim-grocery}
SRC_USER=${SRC_USER:-verisim}
SRC_DB=${SRC_DB:-grocery}
AIRFLOW_CONTAINER=${AIRFLOW_CONTAINER:-airflow-scheduler}
AIRFLOW_WORKER=${AIRFLOW_WORKER:-airflow-worker}
AIRFLOW_DB=${AIRFLOW_DB:-airflow}
DAG_ID=${DAG_ID:-grocery_ingest_api}
WAIT_TICKS=${WAIT_TICKS:-90}   # 90 x 10s = up to 15 min

MARKER='break pair closed by repair-timeclock-break-pairs.sh (t_fa8cad04) - break_end for an unpaired break_start written by the pre-ca5bafa generator (t_a24cfbc6)'

APPLY=0
REREAD=0
DAY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --apply)   APPLY=1 ;;
    --re-read) REREAD=1 ;;
    --date)    shift; DAY="${1:-}" ;;
    -h|--help) sed -n '2,/^set -/p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; echo "usage: bash $(basename "$0") [--apply] [--re-read] [--date YYYY-MM-DD]  (see --help)" >&2; exit 2 ;;
  esac
  shift
done

if [ -n "$DAY" ]; then
  case "$DAY" in
    [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;;
    *) echo "--date wants YYYY-MM-DD, got '$DAY'" >&2; exit 2 ;;
  esac
fi
if [ "$REREAD" = 1 ] && [ "$APPLY" != 1 ]; then
  echo "refusing --re-read without --apply: re-reading an unrepaired source re-ingests the defect" >&2
  exit 2
fi

# docker exec without -i forwards no stdin, so every psql fed by a pipe or
# heredoc below needs it (measured: a stdin-less run reports rc 0 and runs
# nothing — the same trap superset/verify_seed.sh step [4] has).
src_psql() { docker exec -i "$SRC_CONTAINER" psql -U "$SRC_USER" -d "$SRC_DB" "$@"; }
edw_psql() { docker exec -i "$EDW_CONTAINER" psql -U "$EDW_USER" -d "$EDW_DB" "$@"; }

# The day predicate. Both sides spell the day differently: the source column is
# timestamptz, the raw table's is TEXT holding an ISO timestamp with offset.
if [ -n "$DAY" ]; then
  SRC_DAY="event_dt::date = date '$DAY'"
  EDW_DAY="(event_dt::timestamptz)::date = date '$DAY'"
  LABEL="day $DAY"
else
  SRC_DAY="event_dt::date < current_date"
  EDW_DAY="(event_dt::timestamptz)::date < current_date"
  LABEL="every day before today"
fi

# The invariant's own grouping, run against either layer:
#   offenders_sql <relation> <date-expression> <day-predicate>
offenders_sql() {
  cat <<SQL
select employee_id,
       $2 as event_date,
       count(*) filter (where event_type = 'clock_in')    as clock_ins,
       count(*) filter (where event_type = 'clock_out')   as clock_outs,
       count(*) filter (where event_type = 'break_start') as break_starts,
       count(*) filter (where event_type = 'break_end')   as break_ends
from $1
where $3
group by 1,2
having count(*) filter (where event_type = 'clock_in')    <> count(*) filter (where event_type = 'clock_out')
    or count(*) filter (where event_type = 'break_start') <> count(*) filter (where event_type = 'break_end')
order by 2, 1;
SQL
}
SRC_OFFENDERS=$(offenders_sql timeclock.events            'event_dt::date'                  "$SRC_DAY")
EDW_OFFENDERS=$(offenders_sql raw_timeclock.events        '(event_dt::timestamptz)::date'   "$EDW_DAY")

# The open breaks --apply closes: per (employee, day), the last (starts - ends)
# break_starts are the ones without a partner, paired in start-time order. A
# closed pair is left alone, so the apply is idempotent.
OPEN_BREAK_SQL="with per_day as (
    select employee_id, event_dt::date as day,
           count(*) filter (where event_type = 'break_start') as bs,
           count(*) filter (where event_type = 'break_end')   as be
    from timeclock.events
    where $SRC_DAY
    group by 1,2
    having count(*) filter (where event_type = 'break_start')
         > count(*) filter (where event_type = 'break_end')
),
starts as (
    select e.employee_id, e.location_id, e.event_dt,
           e.event_dt::date as day,
           row_number() over (partition by e.employee_id, e.event_dt::date
                              order by e.event_dt) as rn
    from timeclock.events e
    where e.event_type = 'break_start'
      and e.event_dt::date in (select day from per_day)
)"

echo "=== timeclock break pairs — $LABEL"
echo
# One `docker ps`, matched in-shell. `docker ps | grep -qx "$c"` is NOT usable
# under `set -o pipefail`: grep -q exits as soon as it matches, the writer is
# then killed by SIGPIPE (141) on its remaining output, and the pipeline reports
# FAILURE for a container that is running. Measured on a loaded host: 348/1500
# and 467/1500 false negatives — the script refused a healthy slot with
# "container 'postgres' is not running — is this a slot?" (t_3229d512).
if ! PS_NAMES="$(docker ps --format '{{.Names}}')"; then
  echo "docker ps failed — cannot tell whether the stack is up" >&2
  exit 1
fi
for c in "$SRC_CONTAINER" "$EDW_CONTAINER" "$AIRFLOW_CONTAINER"; do
  case $'\n'"$PS_NAMES"$'\n' in
    *$'\n'"$c"$'\n'*) ;;
    *) echo "container '$c' is not running — is this a slot?" >&2; exit 1 ;;
  esac
done

echo "--- SOURCE ($SRC_CONTAINER / timeclock.events) — unpaired (employee, day) pairs"
echo "$SRC_OFFENDERS" | src_psql -f - | sed 's/^/    /'
echo "--- EDW ($EDW_CONTAINER / raw_timeclock.events) — the same predicate"
echo "$EDW_OFFENDERS" | edw_psql -f - | sed 's/^/    /'
echo

OWED=$(printf '%s\nselect count(*) from per_day;\n' "$OPEN_BREAK_SQL" | src_psql -tAf - | tail -1)
OWED=${OWED:-0}

if [ "$APPLY" != 1 ]; then
  echo "report only — nothing written. --apply would close $OWED employee-day(s) of open breaks"
  echo "(the missing half is break_start + 30 minutes; see the header for why that is checkable)."
  if [ "$OWED" != 0 ]; then
    echo "and re-reading is required: the EDW cursor (event_dt) can never reach a back-dated repair."
  fi
  exit 0
fi

echo "--- apply: closing $OWED employee-day(s) of open breaks in the SOURCE (idempotent)"
{
  printf '%s\n' "$OPEN_BREAK_SQL"
  printf 'insert into timeclock.events (employee_id, location_id, event_type, event_dt, notes)\n'
  printf "select s.employee_id, s.location_id, 'break_end', s.event_dt + interval '30 minutes', '%s'\n" "$MARKER"
  printf 'from starts s\n'
  printf 'join per_day p on p.employee_id = s.employee_id and p.day = s.day\n'
  printf 'where s.rn > p.be\n'
  printf 'order by s.event_dt;\n'
} | src_psql | sed 's/^/    /'

if [ -n "$DAY" ]; then
  FIRST_DAY="$DAY"; LAST_DAY="$DAY"
else
  RANGE=$(printf '%s\nselect coalesce(min(day)::text, %s) || %s || coalesce(max(day)::text, %s) from per_day;\n' \
          "$OPEN_BREAK_SQL" "''" "' '" "''" | src_psql -tAf - | tail -1)
  FIRST_DAY=${RANGE%% *}; LAST_DAY=${RANGE##* }
fi
echo "    day(s) to re-read: ${FIRST_DAY:-none} .. ${LAST_DAY:-none}"

echo "--- SOURCE check after the repair (break pairs only; clock punches are untouched)"
{
  printf '%s\n' "$OPEN_BREAK_SQL"
  printf 'select employee_id, event_dt::date as event_date,\n'
  printf '       count(*) filter (where event_type = %s) as break_starts,\n' "'break_start'"
  printf '       count(*) filter (where event_type = %s) as break_ends\n' "'break_end'"
  printf 'from timeclock.events where %s\n' "$SRC_DAY"
  printf 'group by 1,2\nhaving count(*) filter (where event_type = %s) <> count(*) filter (where event_type = %s);\n' "'break_start'" "'break_end'"
} | src_psql -tAf - | sed 's/^/    /'
echo

if [ "$REREAD" != 1 ]; then
  cat <<EOM

now re-read that day into the EDW — the raw table watermarks on event_dt, so the
repaired rows sit below it and no incremental run will ever fetch them:

  docker exec $AIRFLOW_CONTAINER airflow dags trigger $DAG_ID \\
    -c '{"start_dt": "<day>T00:00:00<offset>", "end_dt": "<day>T23:59:59<offset>"}'

or re-run this script with --apply --re-read and it does that and waits.
EOM
  exit 0
fi

if [ -z "${FIRST_DAY:-}" ] || [ "$FIRST_DAY" = "none" ]; then
  echo "nothing was repaired and no --date was given — no window to re-read"
  exit 0
fi

# Build the window in the source's own timezone, as ISO 8601 carrying the offset
# (a naive bound is read in the container's TimeZone, which can shift the window
# off the day it names). to_jsonb renders a timestamptz as ISO 8601 with offset.
WINDOW_SQL="select to_jsonb((date '$FIRST_DAY' + time '00:00')::timestamp at time zone current_setting('TimeZone'))::text
                 || ' ' ||
                 to_jsonb((date '$LAST_DAY' + time '23:59:59')::timestamp at time zone current_setting('TimeZone'))::text;"
WINDOW=$(echo "$WINDOW_SQL" | src_psql -tAf - | tail -1 | tr -d '"')
START=${WINDOW%% *}
END=${WINDOW##* }

RUN_ID="manual__repair_timeclock_$(date -u +%Y%m%dT%H%M%SZ)"
CONF=$(printf '{"start_dt": "%s", "end_dt": "%s"}' "$START" "$END")
echo "--- re-read: $DAG_ID window $START -> $END"
echo "    run_id: $RUN_ID"
docker exec "$AIRFLOW_CONTAINER" airflow dags trigger "$DAG_ID" -r "$RUN_ID" -c "$CONF" -o plain 2>&1 |
  grep -v -e warning -e alembic | tail -2 | sed 's/^/    /'

i=0
STATE=""
while [ "$i" -lt "$WAIT_TICKS" ]; do
  STATE=$(docker exec "$EDW_CONTAINER" psql -U "$EDW_USER" -d "$AIRFLOW_DB" -tAc \
          "select state from dag_run where run_id = '$RUN_ID'")
  case "$STATE" in
    success|failed) break ;;
  esac
  i=$((i + 1))
  sleep 10
done
echo "    run state: ${STATE:-unknown} (after $((i * 10))s)"
echo "--- the timeclock task's own lines for that run"
docker exec "$AIRFLOW_WORKER" sh -c \
  "grep -ho 'timeclock_events[^\"]*' /opt/airflow/logs/dag_id=$DAG_ID/run_id=$RUN_ID/task_id=*timeclock_events*/attempt=*.log 2>/dev/null |
     grep -E 'window|source reports|reconciliation|done' | tail -8" | sed 's/^/    /'

echo "--- EDW check after the re-read (must be empty)"
echo "$EDW_OFFENDERS" | edw_psql -tAf - | sed 's/^/    /'

echo
echo "then assert the invariant itself:"
echo "  docker exec $AIRFLOW_WORKER sh -c 'cd /opt/airflow/dbt/grocery && dbt test --select assert_timeclock_pairs --profiles-dir /opt/airflow/dbt --no-use-colors'"
