#!/usr/bin/env bash
# Prove every rule in data-tests/column_profile.py FIRES — and that the suite
# cannot report a partial profile as clean.
#
# Why this exists (t_0845f224): the harness found 197 degenerate columns that 785
# dbt tests could not see, and in its first hour of real use it produced FOUR
# clean-looking results from broken code — each of which psql still exited 0 on:
#
#   1. `jsonb_build_object` takes at most 100 arguments (50 columns), so one
#      object per table silently errored on mart_vendor_performance (67 columns).
#   2. `TABLESAMPLE` cannot be applied to a VIEW, so every big staging relation
#      errored on dev — data-lab materializes staging as views.
#   3. `--json` into a missing directory raised FileNotFoundError after the work
#      was done.
#   4. `empty_table` findings carried no `n`, so the report print crashed after
#      the JSON had already been written.
#
# A "clean" profile over a relation the harness never actually read is worse than
# no profile. So this test does three things:
#
#   A. builds a THROWAWAY postgres cluster (no docker, no slot, no network) with
#      one fixture per rule plus 51-, 67- and 120-column wide tables, a view and
#      an empty table, runs the SHIPPED column_profile.py against it, and asserts
#      the EXACT finding set — misses and false positives both fail;
#   B. mutates the implementation — one detector disabled per mutant, plus the
#      pre-fix wide-table and view-sampling shapes — and requires the matching
#      finding to disappear (or the run to fail loudly). A stub therefore cannot
#      pass: every rule assertion would go with it;
#   C. pins the report-only contract of full-cycle.sh phase 8b-iii: the phase
#      calls the profile with --json into the log dir and contains no `fail`.
#
# Fail-loud rule: a mutation whose anchor line is no longer in the source FAILS
# this test ("anchor not found") rather than skipping. If the implementation
# changed shape, the mutation must change with it — a silently-skipped mutation
# would leave the rule unpinned, which is the defect class this file exists for.
#
# usage: bash test-column-profile.sh [path/to/column_profile.py]
# Needs: a throwaway postgres cluster, from either postgres SERVER binaries
#        (initdb/pg_ctl — mise's install or /usr/lib/postgresql/*/bin) or docker
#        (`PG_IMAGE`, default postgres:18). Nothing outside a scratch dir is
#        touched; with neither available the run refuses (exit 2) and certifies
#        nothing.

set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PROFILE="${1:-$HERE/../data-tests/column_profile.py}"
FULL_CYCLE="${FULL_CYCLE:-$HERE/full-cycle.sh}"
SHIPPED_RULES="$HERE/../data-tests/rules.json"

FAILS=0
CHECKS=0
check() {     # check <label> <0|1>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() {  # check_eq <label> <got> <want>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then
    echo "  ok   $1"
  else
    echo "  BAD  $1 (got '$2', want '$3')"
    FAILS=$((FAILS + 1))
  fi
}
bye() {
  echo
  if [ "$FAILS" = 0 ]; then
    echo "COLUMN PROFILE TESTS: PASS ($CHECKS assertions)"
    if [ -n "${DOCKER_CT:-}" ]; then
      echo "scratch cluster: $D (container $DOCKER_CT removed; no recursive delete unattended — safe to rm)"
    else
      echo "scratch cluster: $D (stopped; no recursive delete unattended — safe to rm)"
    fi
    exit 0
  fi
  echo "COLUMN PROFILE TESTS: FAIL ($FAILS of $CHECKS assertions)"
  echo "last profile log: $D/run.log"
  exit 1
}

[ -f "$PROFILE" ] || { echo "no such harness: $PROFILE"; exit 2; }

# --- a throwaway cluster -----------------------------------------------------
# Two ways to get one, because the hosts that can run this suite do not agree:
#   * postgres SERVER binaries on the host (a workstation, a CI image);
#   * a throwaway postgres CONTAINER, when docker is available (a slot host: it
#     has docker and the image, but no initdb/pg_ctl/psql on the host — measured
#     on CT106 2026-12-07, where the old code printed `SKIP … exit 3`).
# The container path is what lets the release gate (full-cycle.sh phase 8d) call
# this suite at all; without either, the run REFUSES (exit 2) rather than report
# a verdict it could not produce.
PGBIN=""
for c in "${PGBIN:-}" /usr/lib/postgresql/*/bin "$HOME"/.local/share/mise/installs/postgres/*/bin; do
  [ -n "$c" ] || continue
  if [ -x "$c/initdb" ] && [ -x "$c/pg_ctl" ] && [ -x "$c/psql" ]; then PGBIN="$c"; break; fi
done
PG_IMAGE="${PG_IMAGE:-postgres:18}"
DOCKER_CT=""
if [ -z "$PGBIN" ]; then
  if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
    echo "REFUSED: no postgres server binaries (initdb/pg_ctl/psql) and no working docker."
    echo "         This suite proves the profile harness's rules fire against a THROWAWAY"
    echo "         cluster, so it needs one of the two; nothing was tested."
    exit 2
  fi
fi

D="$(mktemp -d "${TMPDIR:-/tmp}/column-profile-test.XXXXXX")" || exit 2
SOCK="$D/sock"
PORT=54329

if [ -n "$PGBIN" ]; then
  export PATH="$PGBIN:$PATH"
  mkdir -p "$SOCK"
  trap 'pg_ctl -D "$D/pgdata" stop -m immediate >/dev/null 2>&1' EXIT

  initdb -D "$D/pgdata" -U postgres --auth=trust --no-sync -E UTF8 >"$D/initdb.log" 2>&1
  if ! pg_ctl -D "$D/pgdata" -o "-k $SOCK -p $PORT -c listen_addresses='' -c fsync=off" \
          -l "$D/postgres.log" -w start >"$D/pg_ctl.log" 2>&1; then
    echo "BAD: could not start a throwaway postgres cluster ($PGBIN)"; tail -5 "$D/postgres.log"; exit 2
  fi
  createdb -h "$SOCK" -p "$PORT" -U postgres grocery || { echo "BAD: createdb failed"; exit 2; }
  PSQL=(psql -h "$SOCK" -p "$PORT" -U postgres -d grocery -v ON_ERROR_STOP=1 -qtA)
  PSQL_CMD="psql -h $SOCK -p $PORT -U postgres -d grocery"
  CLUSTER_LINE="PostgreSQL $("$PGBIN/postgres" --version | awk '{print $3}') at $SOCK:$PORT (throwaway)"
else
  DOCKER_CT="column-profile-test-$$"
  # POSTGRES_HOST_AUTH_METHOD=trust: a throwaway cluster on a private container
  # network, no published port, removed on exit.
  if ! docker run -d --name "$DOCKER_CT" -e POSTGRES_HOST_AUTH_METHOD=trust \
        -e POSTGRES_DB=grocery "$PG_IMAGE" >"$D/docker.log" 2>&1; then
    echo "BAD: could not start the throwaway postgres container ($PG_IMAGE)"; tail -5 "$D/docker.log"; exit 2
  fi
  trap 'docker rm -f "$DOCKER_CT" >/dev/null 2>&1' EXIT
  # Readiness is a QUERY on the target database, not pg_isready: on a first start
  # the image runs initdb against a TEMPORARY server, and pg_isready answers while
  # that one is up — the fixtures then land in the gap between the temp server
  # stopping and the real one listening ("connection to server on socket
  # \"/var/run/postgresql/.s.PGSQL.5432\" failed: No such file or directory",
  # measured on CT106 2026-12-07). A SELECT against `grocery` cannot pass until the
  # real server, with the database the fixtures need, is accepting connections.
  ready=0
  for _ in $(seq 1 90); do
    if docker exec "$DOCKER_CT" psql -U postgres -d grocery -tAc 'select 1' >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  if [ "$ready" != 1 ]; then
    echo "BAD: the throwaway postgres container never accepted a query on 'grocery'"
    docker logs "$DOCKER_CT" 2>&1 | tail -5
    exit 2
  fi
  PSQL=(docker exec -i "$DOCKER_CT" psql -U postgres -d grocery -v ON_ERROR_STOP=1 -qtA)
  PSQL_CMD="docker exec -i $DOCKER_CT psql -U postgres -d grocery"
  CLUSTER_LINE="PostgreSQL $(docker exec "$DOCKER_CT" postgres --version | awk '{print $3}') in $PG_IMAGE ($DOCKER_CT, throwaway)"
fi

echo "=== column profile rule-fire test"
echo "harness : $PROFILE"
echo "cluster : $CLUSTER_LINE"

# --- fixtures ---------------------------------------------------------------
# One relation per rule. Names are deliberately specific: rules.json's allow
# patterns are schema.table.column globs, and a fixture that a glob accidentally
# covers would prove nothing.
{
  echo "create schema fx;"
  echo
  echo "-- control: a relation with nothing wrong with it (any finding here is a false positive)"
  cat <<'SQL'
create table fx.clean_control (id int, label text, amount numeric, ts timestamptz, note text);
insert into fx.clean_control
select g, 'label-'||g, (g % 97) + 1, timestamptz '2026-01-01' + (g || ' hours')::interval, 'n'||g
from generate_series(1,200) g;
SQL
  echo
  echo "-- all_null"
  cat <<'SQL'
create table fx.probe_all_null (id int, dead_text text);
insert into fx.probe_all_null select g, null from generate_series(1,200) g;
SQL
  echo
  echo "-- all_zero (also constant: one distinct value over >=100 rows)"
  cat <<'SQL'
create table fx.probe_all_zero (id int, zero_count int);
insert into fx.probe_all_zero select g, 0 from generate_series(1,200) g;
SQL
  echo
  echo "-- constant"
  cat <<'SQL'
create table fx.probe_constant (id int, status text);
insert into fx.probe_constant select g, 'settled' from generate_series(1,200) g;
SQL
  echo
  echo "-- negative_measure ('price' is a MEASURE_HINT; min < 0 is a finding)"
  cat <<'SQL'
create table fx.probe_negative (id int, unit_price numeric);
insert into fx.probe_negative
select g, case when g % 10 = 0 then -5.00 else (g % 50) + 1 end from generate_series(1,200) g;
SQL
  echo
  echo "-- future_dates"
  cat <<'SQL'
create table fx.probe_future_ts (id int, observed_ts timestamptz);
insert into fx.probe_future_ts select g, now() + (g || ' days')::interval from generate_series(1,200) g;
SQL
  echo
  echo "-- a by-design future date: rules.json allows *.valid_until"
  cat <<'SQL'
create table fx.probe_allowable (id int, valid_until timestamptz);
insert into fx.probe_allowable select g, now() + (g || ' days')::interval from generate_series(1,200) g;
SQL
  echo
  echo "-- empty_table"
  echo "create table fx.probe_empty_table (id int, payload text);"
  echo
  echo "-- a 200-row VIEW: staging is views, and TABLESAMPLE cannot be applied to one"
  cat <<'SQL'
create table fx.view_src (id int, dead_text text, label text);
insert into fx.view_src select g, null, 'label-'||g from generate_series(1,200) g;
create view fx.probe_view as select id, dead_text, label from fx.view_src;
SQL
  echo
  # wide tables: the pre-fix harness passed 2*n arguments to ONE jsonb_build_object,
  # which caps at 100 -> any table over 50 columns errored while psql exited 0.
  # 51 = the first width that breaks the single-object shape, 67 = the mart that
  # actually broke, 120 = three chunks.
  for n in 51 67 120; do
    echo "-- wide table: $n columns, one planted all-NULL column in the last chunk"
    printf 'create table fx.probe_wide_%s (\n  id int' "$n"
    for ((i = 1; i <= n - 2; i++)); do printf ',\n  c%03d text' "$i"; done
    printf ',\n  dead_payload text\n);\n'
    printf 'insert into fx.probe_wide_%s\nselect g' "$n"
    for ((i = 1; i <= n - 2; i++)); do printf ", 'v-'||g||'-%03d'" "$i"; done
    printf ', null from generate_series(1,200) g;\n\n'
  done
} >"$D/fixtures.sql"

if ! "${PSQL[@]}" -f - <"$D/fixtures.sql" >"$D/fixtures.out" 2>"$D/fixtures.err"; then
  echo "BAD: fixtures failed to load"; cat "$D/fixtures.err"; exit 2
fi

# rules with the allow-list emptied: the detectors, not the suppression list, are
# what this file tests. (The suppression list gets its own case below.)
echo '{"allow": []}' >"$D/rules-none.json"
# sampling forced on at 50 rows, so both a table and a VIEW cross the threshold
echo '{"allow": [], "sample_above_rows": 50}' >"$D/rules-sample.json"

# --- runners ----------------------------------------------------------------
RC=0
run_profile() {  # run_profile <script> <json> <rules-file> [extra args...]
  local script=$1 json=$2 rules=$3
  shift 3
  python3 "$script" --host fixture-cluster --psql-cmd "$PSQL_CMD" \
    --rules "$rules" --json "$json" "$@" >"$D/run.log" 2>&1
  RC=$?
}
findings_of() {  # findings_of <json> -> "rule|table|column" lines, sorted
  python3 - "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
for f in d["findings"]:
    print(f'{f["rule"]}|{f["table"]}|{f["column"]}')
PY
}
# the expected finding set, minus one rule's findings (what a mutant must produce)
without_rule() { grep -v "^$1|" "$D/expected.txt" || true; }

# --- A: the shipped harness on the fixtures ---------------------------------
# 13 relations; 5+2+2+2+2+2+2+2+3+3+51+67+120 = 263 columns. Both numbers are
# asserted because a relation that silently errored disappears from BOTH.
EXPECTED_REL=13
EXPECTED_COLS=263

cat >"$D/expected.txt" <<'EOF'
all_null|fx.probe_all_null|dead_text
all_null|fx.probe_view|dead_text
all_null|fx.probe_wide_120|dead_payload
all_null|fx.probe_wide_51|dead_payload
all_null|fx.probe_wide_67|dead_payload
all_null|fx.view_src|dead_text
all_zero|fx.probe_all_zero|zero_count
constant|fx.probe_all_zero|zero_count
constant|fx.probe_constant|status
empty_table|fx.probe_empty_table|*
future_dates|fx.probe_allowable|valid_until
future_dates|fx.probe_future_ts|observed_ts
negative_measure|fx.probe_negative|unit_price
EOF
sort -o "$D/expected.txt" "$D/expected.txt"

echo
echo "--- A: every rule fires on the shipped harness ---"
run_profile "$PROFILE" "$D/shipped.json" "$D/rules-none.json"
check_eq "exit code is 1 (findings reported)" "$RC" 1
check "the profile JSON was written" "$([ -s "$D/shipped.json" ] && echo 0 || echo 1)"
check_eq "relation count" \
  "$(grep -oE 'profiled [0-9]+ relations' "$D/run.log" | awk '{print $2}')" "$EXPECTED_REL"
check_eq "column count" \
  "$(grep -oE '[0-9]+ columns' "$D/run.log" | awk '{print $1}')" "$EXPECTED_COLS"

findings_of "$D/shipped.json" | sort >"$D/actual.txt"
if diff -u "$D/expected.txt" "$D/actual.txt" >"$D/expected.diff"; then
  check "the finding set is exactly the fixture set (no miss, no false positive)" 0
else
  check "the finding set is exactly the fixture set (no miss, no false positive)" 1
  sed -n '1,40p' "$D/expected.diff" | sed 's/^/       /'
fi
for rule in empty_table all_null all_zero constant negative_measure future_dates; do
  check_eq "rule '$rule' fired" "$(grep -c "^$rule|" "$D/actual.txt")" \
    "$(grep -c "^$rule|" "$D/expected.txt")"
done
# the wide-table case, asserted rather than commented: each wide table must be
# present AND carry its planted degeneracy. A single jsonb_build_object per table
# errors at >50 columns, and the relation then vanishes from the profile.
for n in 51 67 120; do
  check "wide table fx.probe_wide_$n ($n columns) is profiled, not silently skipped" \
    "$(grep -q "^all_null|fx.probe_wide_$n|dead_payload$" "$D/actual.txt" && echo 0 || echo 1)"
done
check_eq "the empty table is reported once, not once per column" \
  "$(grep -c "empty_table|fx.probe_empty_table" "$D/actual.txt")" 1
check_eq "the clean control produces no finding" \
  "$(grep -c "|fx.clean_control|" "$D/actual.txt")" 0

# --- A2: rules.json still suppresses what it claims --------------------------
echo
echo "--- A2: the shipped allow-list suppresses a by-design column, and only that ---"
run_profile "$PROFILE" "$D/shipped-rules.json" "$SHIPPED_RULES"
check_eq "exit code is still 1" "$RC" 1
findings_of "$D/shipped-rules.json" | sort >"$D/actual-rules.txt"
grep -v '^future_dates|fx.probe_allowable|valid_until$' "$D/expected.txt" >"$D/expected-rules.txt"
if diff -u "$D/expected-rules.txt" "$D/actual-rules.txt" >"$D/rules.diff"; then
  check "the *.valid_until entry suppresses exactly that finding" 0
else
  check "the *.valid_until entry suppresses exactly that finding" 1
  sed -n '1,20p' "$D/rules.diff" | sed 's/^/       /'
fi

# --- A3: must_not_regress is never swallowed by --baseline -------------------
# The shipped baseline still carries ~160 findings, so "it is in the baseline" is
# how the next transport-cost regression would be filed as noise. A column on the
# must_not_regress list must survive that filter, and nothing else may.
echo
echo "--- A3: a must-not-regress column is re-reported from inside a baseline ---"
cat >"$D/rules-mnr.json" <<'EOF'
{"allow": [], "must_not_regress": [
  {"column": "fx.probe_all_null.dead_text",
   "why": "fixture: stands in for staging.stg_transport_loads.distance_miles, the column whose literal-NULL regression published 100% NULL transport cost for weeks"}
]}
EOF
echo '{"allow": [], "must_not_regress": [{"column": "fx.probe_all_null.dead_text"}]}' \
  >"$D/rules-mnr-nowhy.json"

# (1) record a baseline WITH the entry in place, so the finding is "known"
run_profile "$PROFILE" "$D/mnr-rec.json" "$D/rules-mnr.json" \
  --record-baseline "$D/mnr-baseline.json"
check_eq "recording a baseline that includes the finding still exits 1" "$RC" 1
check "the baseline file carries the finding" \
  "$(grep -q '"table": "fx.probe_all_null"' "$D/mnr-baseline.json" && echo 0 || echo 1)"
check "the baseline file carries the guard's why" \
  "$(grep -q '"must_not_regress"' "$D/mnr-baseline.json" && echo 0 || echo 1)"

# (2) the same baseline under rules WITHOUT the entry suppresses everything
run_profile "$PROFILE" "$D/mnr-nog.json" "$D/rules-none.json" --baseline "$D/mnr-baseline.json"
check_eq "without the entry the baseline suppresses everything (exit 0)" "$RC" 0

# (3) with the entry the finding survives the baseline
run_profile "$PROFILE" "$D/mnr-recheck.json" "$D/rules-mnr.json" --baseline "$D/mnr-baseline.json"
check_eq "with the entry the finding survives the baseline (exit 1)" "$RC" 1
check "the report names it under MUST-NOT-REGRESS" \
  "$(grep -q '## MUST-NOT-REGRESS' "$D/run.log" && echo 0 || echo 1)"
check_eq "only the guarded finding is re-reported" "$(grep -c 'REGRESSION' "$D/run.log")" 1
check "the JSON output marks it must_not_regress" \
  "$(grep -q '"must_not_regress"' "$D/mnr-recheck.json" && echo 0 || echo 1)"

# (4) an entry with no why is refused, like a reasonless allow entry
run_profile "$PROFILE" "$D/mnr-nowhy.json" "$D/rules-mnr-nowhy.json"
check_eq "a must_not_regress entry with no why is refused (exit 2)" "$RC" 2
check "the refusal says which entry" \
  "$(grep -q 'must_not_regress entry without a why' "$D/run.log" && echo 0 || echo 1)"

# --- B: mutations — each rule must be load-bearing --------------------------
echo
echo "--- B: mutation — disable one detector, its finding must disappear ---"
mutate() {  # mutate <label> <anchor line> <replacement line> -> 0 if the edit landed
  local label=$1
  local anchor=$2
  local repl=$3
  local dst="$D/mut_$label.py"
  cp "$PROFILE" "$dst" || return 1
  if ! grep -qF -- "$anchor" "$dst"; then
    echo "  anchor not found for mutation '$label' — update the mutation, do not skip it:" >&2
    echo "    $anchor" >&2
    return 1
  fi
  python3 - "$dst" "$anchor" "$repl" <<'PY' || return 1
import sys
path, old, new = sys.argv[1], sys.argv[2], sys.argv[3]
src = open(path).read()
if src.count(old) != 1:
    sys.exit(f"anchor appears {src.count(old)} times, refusing an ambiguous mutation")
open(path, "w").write(src.replace(old, new))
PY
}

# Mutations replace `if <detector>:` with `if False and <detector>:` — the rule's
# append is unreachable, everything else in the harness is untouched.
while IFS='|' read -r rule anchor repl; do
  echo
  echo "  mutant: $rule"
  if ! mutate "$rule" "$anchor" "$repl"; then
    check "mutation '$rule' applied" 1
    continue
  fi
  check "mutation '$rule' applied" 0
  run_profile "$D/mut_$rule.py" "$D/mut_$rule.json" "$D/rules-none.json"
  # the mutant must still produce a well-formed profile; it just cannot see this class
  check_eq "  mutant '$rule' still writes a profile and exits 1" "$RC" 1
  findings_of "$D/mut_$rule.json" | sort >"$D/mut_$rule.txt"
  without_rule "$rule" >"$D/want_$rule.txt"
  if diff -u "$D/want_$rule.txt" "$D/mut_$rule.txt" >"$D/mut_$rule.diff"; then
    check "  mutant '$rule': exactly that rule's findings are gone, nothing else moved" 0
  else
    check "  mutant '$rule': exactly that rule's findings are gone, nothing else moved" 1
    sed -n '1,20p' "$D/mut_$rule.diff" | sed 's/^/       /'
  fi
done <<'MUT'
empty_table|if n == 0 and not allowed(rules, name, "*"):|if False and n == 0 and not allowed(rules, name, "*"):
all_null|if n and nulls == n:|if False and n and nulls == n:
all_zero|if mnf == 0.0 and mxf == 0.0 and n > 0 and distinct is not None:|if False and mnf == 0.0 and mxf == 0.0 and n > 0 and distinct is not None:
constant|if distinct == 1 and n >= constant_min:|if False and distinct == 1 and n >= constant_min:
negative_measure|if any(k in lc for k in MEASURE_HINT) and not any(k in lc for k in EXEMPT_NEGATIVE):|if False and any(k in lc for k in MEASURE_HINT) and not any(k in lc for k in EXEMPT_NEGATIVE):
future_dates|if n and fut / n > future_ratio:|if False and n and fut / n > future_ratio:
MUT

# a stub: evaluate() returns nothing. Every rule assertion above would go with
# it, which is the whole point — the test cannot pass for a cleaner that finds
# nothing.
echo
echo "  mutant: stub (evaluate returns no findings)"
if mutate stub "    return findings" "    return []  # MUTANT: a cleaner that finds nothing"; then
  check "stub mutation applied" 0
  run_profile "$D/mut_stub.py" "$D/mut_stub.json" "$D/rules-none.json"
  check_eq "  stub exits 0 (it 'found' nothing)" "$RC" 0
  check_eq "  stub reports zero findings — so the fixture assertions are load-bearing" \
    "$(findings_of "$D/mut_stub.json" | wc -l | tr -d ' ')" 0
else
  check "stub mutation applied" 1
fi

# --- B2: the two historical "clean-looking" shapes ---------------------------
echo
echo "--- B2: pre-fix wide-table shape (one jsonb_build_object) must FAIL LOUDLY ---"
if mutate nochunk "chunks, n = [], 40  # jsonb_build_object caps at 100 args" \
                  "chunks, n = [], 1000  # MUTANT: the pre-fix single-object shape"; then
  check "wide-table mutation applied" 0
  run_profile "$D/mut_nochunk.py" "$D/mut_nochunk.json" "$D/rules-none.json"
  check_eq "  the >50-column table makes the harness exit 3, not report a clean profile" "$RC" 3
  check "  the failure names a SQL error" \
    "$(grep -q 'SQL error' "$D/run.log" && echo 0 || echo 1)"
  check "  no profile is left behind to be mistaken for a verdict" \
    "$([ -s "$D/mut_nochunk.json" ] && echo 1 || echo 0)"
else
  check "wide-table mutation applied" 1
fi

echo
echo "--- B2: pre-fix sampling shape (TABLESAMPLE on a VIEW) must FAIL LOUDLY ---"
# sampling is only attempted above sample_above_rows, so this run forces it at 50
# rows: fx.probe_view (a view, 200 rows) then crosses the threshold. The shipped
# gate on pg_class.relkind bounds it with `limit`; the pre-fix sampler errors.
run_profile "$PROFILE" "$D/sampled.json" "$D/rules-sample.json"
check_eq "  the shipped relkind gate profiles the view (exit 1, findings)" "$RC" 1
check "  the 200-row view is still profiled when sampling is forced on" \
  "$(grep -q '^all_null|fx.probe_view|dead_text$' <(findings_of "$D/sampled.json") && echo 0 || echo 1)"
if mutate nosample "where c.relkind in ('r','p') and" "where c.relkind in ('r','p','v') and"; then
  check "view-sampling mutation applied" 0
  run_profile "$D/mut_nosample.py" "$D/mut_nosample.json" "$D/rules-sample.json"
  check_eq "  TABLESAMPLE on a view makes the harness exit 3, not report a partial profile" "$RC" 3
  check "  the failure names a SQL error" \
    "$(grep -q 'SQL error' "$D/run.log" && echo 0 || echo 1)"
else
  check "view-sampling mutation applied" 1
fi

# --- C: full-cycle.sh phase 8b-iii is report-only ---------------------------
echo
echo "--- C: full-cycle.sh runs the profile in phase 8b-iii, report-only ---"
check "full-cycle.sh calls column_profile.py" \
  "$(grep -q "column_profile.py" "$FULL_CYCLE" && echo 0 || echo 1)"
check "it passes --json into the cycle's log directory" \
  "$(grep -qE 'column-profile.*\.json' "$FULL_CYCLE" && echo 0 || echo 1)"
BLOCK="$D/phase8b.txt"
# The range must stop at the NEXT sub-phase (8b-iv), not at 8c. 8b-iv is the
# live-tier battery and it calls fail() by design, so a 8b-iii..8c range would
# report this phase as non-report-only for a failure that belongs to another
# phase — the suite was red on main for exactly that reason until t_bfa91143
# (it had never run: without a throwaway cluster it exited 3 before part C).
# If the 8b-iv marker ever disappears the range widens again and this goes red,
# which is the correct direction for a pin.
sed -n '/# 8b-iii:/,/# 8b-iv:/p' "$FULL_CYCLE" >"$BLOCK"
check "the phase block is findable between the 8b-iii and 8b-iv markers" \
  "$([ -s "$BLOCK" ] && echo 0 || echo 1)"
check "the block stops at 8b-iv (not at 8c, where another phase's fail() lives)" \
  "$(grep -q '# 8b-iv:' "$BLOCK" && echo 0 || echo 1)"
check "the phase never calls fail() — it is report-only until the findings are cleared" \
  "$(grep -qE '(^|[^a-z_])fail[ ]' "$BLOCK" && echo 1 || echo 0)"
check "the phase prints a single column-profile: summary line" \
  "$(grep -q 'column-profile:' "$BLOCK" && echo 0 || echo 1)"

bye
