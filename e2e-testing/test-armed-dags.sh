#!/usr/bin/env bash
# test-armed-dags.sh — offline guard for the cycle's ARMED DAG set (t_dee9a636).
#
# The defect this guards: a wipe recreates every `dag` row PAUSED, and
# `full-cycle.sh` used to unpause six of the nine DAGs that infra's
# `app-layer.sh` calls ARMED_DAGS. The cycle therefore passed its own gates and
# handed back a slot that `deploy.sh <vmid> --inspect` reported as
# `provisioned=no` (the symptom of t_e8bf6977, measured on test/107: six
# `cli_dag_unpause` rows at 23:29, grocery_freshness /
# airflow_metadata_maintenance / exec_report_s3_export still `is_paused=t`).
#
# Two halves, both offline (no docker, no Airflow, no slot):
#
#   * STATIC — the shipped lists. ARMED_DAGS must equal the recorded contract and
#     infra's ARMED_DAGS when infra is on the host; every name phase 6 unpauses
#     must be in it; ARM_ONLY_DAGS must be a disjoint subset; and the phase-6 six
#     plus ARM_ONLY_DAGS must cover ARMED_DAGS EXACTLY, so a DAG cannot be in the
#     list and armed by nobody (or armed by a block and missing from the list).
#     Three mutants in throwaway copies prove each rule has teeth.
#   * DYNAMIC — phase_arm() with a stubbed `docker`: the arm must unpause every
#     ARMED_DAGS name in list order, read the set back from the `dag` table and
#     judge it (paused / missing / unreadable), and wait for the scheduled-only
#     DAGs' catch-up runs and judge their OUTCOME. The functions are EXTRACTED
#     from full-cycle.sh, so this measures the shipped bytes.
#
# usage: bash test-armed-dags.sh [path/to/full-cycle.sh]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/full-cycle.sh}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0
CHECKS=0
check() {   # check <label> <result: 0 = ok, anything else = bad>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
die() {
  echo
  echo "ARMED-DAG TESTS: FAIL — $*"
  exit 1
}

# The contract as recorded here, i.e. the nine infra's app-layer.sh arms. Recorded
# rather than derived because this half must be able to run on a host that has no
# infra checkout; when infra IS present the test compares against infra's file
# too, so this literal cannot quietly rot. Adding a DAG to a provisioned slot
# means editing infra's ARMED_DAGS, this list, and full-cycle.sh together — which
# is the point of the card: the two lists are one contract.
EXPECTED_ARMED="grocery_complete_pipeline grocery_dbt grocery_freshness grocery_ingest_api
grocery_semantic_serve grocery_ops_volume grocery_retention airflow_metadata_maintenance
exec_report_s3_export"

echo "=== the cycle's ARMED DAG set"
echo "script: $SCRIPT"

var_value() {  # var_value <file> <NAME> — the shipped assignment, evaluated
  local file="$1" name="$2"
  (
    unset "$name"
    eval "$(awk -v n="$name" 'index($0, n "=") == 1 { p = 1 } p { print } p && $0 !~ /\\$/ { exit }' "$file")"
    printf '%s' "${!name}"
  ) 2>/dev/null
}

phase6_armed() {  # -> the dag names phase_pipeline unpauses, one per line
  sed -n '/^phase_pipeline() {/,/^}/p' "$1" |
    sed -n "s/^[[:space:]]*airflow dags unpause -y \([a-z_][a-z0-9_]*\).*/\1/p"
}

words_sorted() { printf '%s\n' $1 | grep -E '.' | sort -u | paste -sd' ' -; }

set_extra() {  # set_extra <superset-words> <subset-words> -> subset words NOT in superset
  local sup=" $1 " w out=""
  for w in $2; do case "$sup" in *" $w "*) ;; *) out="$out $w" ;; esac; done
  printf '%s' "${out# }"
}

set_common() {  # set_common <a-words> <b-words> -> words present in BOTH
  local a=" $1 " w out=""
  for w in $2; do case "$a" in *" $w "*) out="$out $w" ;; esac; done
  printf '%s' "${out# }"
}

dup_words() {  # dup_words <words> -> words appearing more than once
  printf '%s\n' $1 | grep -E '.' | sort | uniq -d | paste -sd' ' -
}

# --- static: the shipped lists ---------------------------------------------
ARMED="$(var_value "$SCRIPT" ARMED_DAGS)"
ARM_ONLY="$(var_value "$SCRIPT" ARM_ONLY_DAGS)"
P6="$(phase6_armed "$SCRIPT" | paste -sd' ' -)"

[ -n "$ARMED" ] || die "ARMED_DAGS is not in $SCRIPT"
[ -n "$ARM_ONLY" ] || die "ARM_ONLY_DAGS is not in $SCRIPT"
[ -n "$P6" ] || die "no 'airflow dags unpause' line found in phase_pipeline()"

[ -z "$(dup_words "$ARMED")" ] && check "ARMED_DAGS has no duplicate name" 0 \
  || check "ARMED_DAGS has no duplicate name ($(dup_words "$ARMED"))" 1

missing="$(set_extra "$ARMED" "$(printf '%s\n' $EXPECTED_ARMED | paste -sd' ' -)")"
extra="$(set_extra "$(printf '%s\n' $EXPECTED_ARMED | paste -sd' ' -)" "$ARMED")"
if [ -z "$missing$extra" ]; then
  check "ARMED_DAGS equals the recorded contract ($(printf '%s\n' $ARMED | grep -c .) names)" 0
else
  check "ARMED_DAGS equals the recorded contract (missing:${missing:-none} unexpected:${extra:-none})" 1
fi

# infra's file is the authority when it is on the host (this is the cross-repo
# half: the card exists because the two lists diverged). Absent infra, say so —
# a check that cannot run is not a pass, but it is not a failure of the tree.
INFRA=""
for c in "${INFRA_DIR:-}" "$HOME/deploy/infra" "$HOME/mirror/infra" "$HERE/../infra"; do
  if [ -n "$c" ] && [ -f "$c/scripts/app-layer.sh" ]; then INFRA="$c"; break; fi
done
if [ -z "$INFRA" ]; then
  echo "  SKIP infra/scripts/app-layer.sh not found (set INFRA_DIR to cross-check the two lists)"
else
  INFRA_ARMED="$(awk '/^ARMED_DAGS=\(/ { p = 1 }
                       p { line = $0; sub(/^ARMED_DAGS=\(/, "", line)
                           gsub(/[()\\]/, " ", line); print line
                           if (index($0, ")") > 0) exit }' \
      "$INFRA/scripts/app-layer.sh" | paste -sd' ' -)"
  if [ -z "$INFRA_ARMED" ]; then
    check "infra ARMED_DAGS is readable at $INFRA/scripts/app-layer.sh" 1
  else
    miss="$(set_extra "$(printf '%s\n' $INFRA_ARMED | paste -sd' ' -)" "$ARMED")"
    ext="$(set_extra "$ARMED" "$(printf '%s\n' $INFRA_ARMED | paste -sd' ' -)")"
    if [ -z "$miss$ext" ]; then
      check "ARMED_DAGS equals infra's ARMED_DAGS ($INFRA)" 0
    else
      check "ARMED_DAGS equals infra's ARMED_DAGS (cycle-missing:${miss:-none} cycle-only:${ext:-none})" 1
    fi
  fi
fi

p6_not_armed="$(set_extra "$ARMED" "$P6")"
[ -z "$p6_not_armed" ] && check "every phase-6 unpause names an ARMED_DAGS DAG" 0 \
  || check "every phase-6 unpause names an ARMED_DAGS DAG (not armed: $p6_not_armed)" 1

only_not_armed="$(set_extra "$ARMED" "$ARM_ONLY")"
[ -z "$only_not_armed" ] && check "every ARM_ONLY_DAGS name is in ARMED_DAGS" 0 \
  || check "every ARM_ONLY_DAGS name is in ARMED_DAGS (missing: $only_not_armed)" 1

both="$(set_common "$P6" "$ARM_ONLY")"
[ -z "$both" ] && check "ARM_ONLY_DAGS is disjoint from the phase-6 six" 0 \
  || check "ARM_ONLY_DAGS is disjoint from the phase-6 six (overlap: $both)" 1

uncovered="$(set_extra "$P6 $ARM_ONLY" "$ARMED")"
[ -z "$uncovered" ] && check "phase-6 six + ARM_ONLY_DAGS cover ARMED_DAGS exactly" 0 \
  || check "phase-6 six + ARM_ONLY_DAGS cover ARMED_DAGS exactly (armed by nobody: $uncovered)" 1

# --- static mutants: the rules above must fire when the tree drifts ---------
mutant() {  # mutant <name> <sed-expr> -> path to a mutated copy
  local out="$WORK/$1.sh"
  sed "$2" "$SCRIPT" > "$out"
  cmp -s "$out" "$SCRIPT" && die "mutant '$1' did not change the tree"
  printf '%s' "$out"
}

M1="$(mutant drop-phase6-serve 's/^\([[:space:]]*\)airflow dags unpause -y grocery_semantic_serve .*$/\1true/')"
u="$(set_extra "$(phase6_armed "$M1" | paste -sd' ' -) $(var_value "$M1" ARM_ONLY_DAGS)" "$(var_value "$M1" ARMED_DAGS)")"
case "$u" in
  *grocery_semantic_serve*) check "a phase-6 unpause dropped from the body is caught (names grocery_semantic_serve)" 0 ;;
  *) check "a phase-6 unpause dropped from the body is caught (got: '${u:-nothing}')" 1 ;;
esac

M2="$(mutant drop-armed-freshness 's/ grocery_freshness \\$//')"
x="$(set_extra "$(var_value "$M2" ARMED_DAGS)" "$(var_value "$M2" ARM_ONLY_DAGS)")"
case "$x" in
  *grocery_freshness*) check "a name dropped from ARMED_DAGS but kept in ARM_ONLY_DAGS is caught" 0 ;;
  *) check "a name dropped from ARMED_DAGS but kept in ARM_ONLY_DAGS is caught (got: '${x:-nothing}')" 1 ;;
esac

M3="$(mutant extra-arm-only 's/^ARM_ONLY_DAGS="\${ARM_ONLY_DAGS:-/ARM_ONLY_DAGS="${ARM_ONLY_DAGS:-bogus_dag /')"
y="$(set_extra "$(var_value "$M3" ARMED_DAGS)" "$(var_value "$M3" ARM_ONLY_DAGS)")"
case "$y" in
  *bogus_dag*) check "an ARM_ONLY_DAGS name with no ARMED_DAGS row is caught" 0 ;;
  *) check "an ARM_ONLY_DAGS name with no ARMED_DAGS row is caught (got: '${y:-nothing}')" 1 ;;
esac

# --- dynamic: phase_arm() against a stubbed docker --------------------------
{
  awk '/^ARMED_DAGS=/,/^ARM_ONLY_DAGS=/' "$SCRIPT" | sed '$d'
  awk '/^ARM_ONLY_DAGS=/,/^$/' "$SCRIPT" | sed '/^$/,$d'
  sed -n '/^ARM_MAX_MIN=/,/^$/p' "$SCRIPT" | sed '/^$/,$d'
  sed -n '/^armed_dag_sql() {/,/^}/p' "$SCRIPT"
  sed -n '/^arm_only_dag_sql() {/,/^}/p' "$SCRIPT"
  sed -n '/^arm_slot() {/,/^}/p' "$SCRIPT"
  sed -n '/^phase_arm() {/,/^}/p' "$SCRIPT"
} > "$WORK/phase9.sh"
for want in armed_dag_sql arm_only_dag_sql arm_slot phase_arm; do
  grep -q "^$want() {" "$WORK/phase9.sh" || die "$want() is not extractable from $SCRIPT"
done

FAILED=""
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED="$FAILED $1"; }
# shellcheck disable=SC1090
. "$WORK/phase9.sh"
type phase_arm >/dev/null 2>&1 || die "phase_arm() is not callable after extraction"

mkdir -p "$WORK/stub"
cat > "$WORK/stub/docker" <<'EOS'
#!/usr/bin/env bash
# Answers phase_arm()'s three reads from $FC_STUB_STATE and records the unpause
# calls it was asked to make (order preserved).
state="${FC_STUB_STATE:?FC_STUB_STATE unset}"
case "$1" in
  exec)
    case "$*" in
      *"airflow dags unpause -y "*)
        cmd="$*"; printf '%s\n' "${cmd##*unpause -y }" >> "$state/unpaused"; exit 0 ;;
      *"from dag where"*)
        if [ "$(cat "$state/dag.txt" 2>/dev/null)" = "__PSQL_ERROR__" ]; then
          echo "psql: error: could not connect to server: Connection refused" >&2
          exit 2
        fi
        cat "$state/dag.txt" 2>/dev/null; exit 0 ;;
      *"select run_id from dag_run"*)
        cat "$state/before.txt" 2>/dev/null; exit 0 ;;
      *"select dag_id || ' ' || run_id"*)
        n=$(cat "$state/calls" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$state/calls"
        f="$state/resp.$n"
        [ -f "$f" ] || f="$(ls "$state"/resp.* | sort -t. -k2 -n | tail -1)"
        cat "$f"; exit 0 ;;
    esac ;;
esac
echo "stub docker: unexpected call: $*" >&2
exit 3
EOS
chmod +x "$WORK/stub/docker"
export PATH="$WORK/stub:$PATH"

scenario() {  # scenario <name> -> path to an empty answer dir
  local d="$WORK/$1"
  rm -rf "$d"; mkdir -p "$d"
  printf '%s\n' "$d"
}

armed_rows() {  # armed_rows <dag>... -> "<dag>|f" rows (the armed state)
  local d
  for d in "$@"; do printf '%s|f\n' "$d"; done
}

run_arm() {  # run_arm <scenario> -> sets OUT, RC, FAILED, CALLS
  # phase_arm runs in THIS shell (its output redirected to a file, not captured
  # with $( … )): a command substitution runs it in a subshell and loses the
  # FAILED that fail() appends to, which is half of what these cases assert.
  export FC_STUB_STATE="$WORK/$1"
  FAILED=""
  phase_arm > "$FC_STUB_STATE/out.txt" 2>&1; RC=$?
  OUT="$(cat "$FC_STUB_STATE/out.txt")"
  CALLS="$(cat "$FC_STUB_STATE/unpaused" 2>/dev/null | paste -sd' ' -)"
}

ALL_NINE="$(printf '%s\n' $ARMED | paste -sd' ' -)"
N_ARMED="$(printf '%s\n' $ARMED | grep -c .)"

# 1. control: nine armed rows, no catch-up run minted
SC="$(scenario control)"
armed_rows $ARMED > "$SC/dag.txt"; : > "$SC/before.txt"; printf '\n' > "$SC/resp.1"
ARM_GRACE_S=1 ARM_POLL_S=1 ARM_MAX_MIN=1
run_arm control
case "$OUT" in
  *"PASS  armed DAG set ($N_ARMED/$N_ARMED unpaused"*) check "control: phase_arm reports the armed set as PASS" 0 ;;
  *) check "control: phase_arm reports the armed set as PASS (got: $(printf '%s' "$OUT" | grep 'DAG set' | head -1))" 1 ;;
esac
[ -z "$FAILED" ] && check "control: no phase failure" 0 || check "control: no phase failure (FAILED=$FAILED)" 1
[ "$CALLS" = "$ALL_NINE" ] && check "control: every ARMED_DAGS name is unpaused, in list order" 0 \
  || check "control: every ARMED_DAGS name is unpaused, in list order (got: $CALLS)" 1
case "$OUT" in
  *"NOTE: no catch-up run was minted"*) check "control: an absent catch-up run is a NOTE, not a failure" 0 ;;
  *) check "control: an absent catch-up run is a NOTE, not a failure" 1 ;;
esac

# 2. one row still paused -> phase failure naming it
SC="$(scenario paused)"
armed_rows $ARMED | sed 's/^grocery_freshness|f$/grocery_freshness|t/' > "$SC/dag.txt"
: > "$SC/before.txt"; printf '\n' > "$SC/resp.1"
run_arm paused
case "$OUT" in
  *"PAUSED grocery_freshness"*) check "a still-paused row is named" 0 ;;
  *) check "a still-paused row is named" 1 ;;
esac
case "$FAILED" in
  *arm*) check "a still-paused row fails the phase" 0 ;;
  *) check "a still-paused row fails the phase (FAILED=$FAILED)" 1 ;;
esac

# 3. a name with no dag row (the instance does not ship it)
SC="$(scenario missing)"
armed_rows $ARMED | grep -v '^exec_report_s3_export|' > "$SC/dag.txt"
: > "$SC/before.txt"; printf '\n' > "$SC/resp.1"
run_arm missing
case "$OUT" in
  *"MISSING exec_report_s3_export"*) check "a name with no dag row is reported MISSING" 0 ;;
  *) check "a name with no dag row is reported MISSING" 1 ;;
esac
case "$FAILED" in
  *arm*) check "a missing dag row fails the phase" 0 ;;
  *) check "a missing dag row fails the phase (FAILED=$FAILED)" 1 ;;
esac

# 4. unreadable dag table -> UNVERIFIED, never a pass
SC="$(scenario unreadable)"
printf '__PSQL_ERROR__\n' > "$SC/dag.txt"
: > "$SC/before.txt"; printf '\n' > "$SC/resp.1"
run_arm unreadable
case "$OUT" in
  *"the arm was NOT checked"*) check "an unreadable dag table fails as UNVERIFIED" 0 ;;
  *) check "an unreadable dag table fails as UNVERIFIED" 1 ;;
esac

# 4b. the live boolean-rendering bug: `dag_id || '|' || is_paused` yields
#     "false"/"true" (anynonarray cast), not the t/f `psql -tA` prints for a bare
#     boolean. Phase 9's first live run on test/107 read all nine armed rows as
#     MISSING for exactly this. An armed set in that spelling must be ARMED.
#     The stub answers the shipped SQL, which now renders t/f itself; this case
#     feeds the other spelling to prove the parser accepts both.
SC="$(scenario armed-bool-words)"
sed 's/|f$/|false/' "$WORK/control/dag.txt" > "$SC/dag.txt"
: > "$SC/before.txt"; printf '\n' > "$SC/resp.1"
ARM_GRACE_S=1 ARM_POLL_S=1 ARM_MAX_MIN=1
run_arm armed-bool-words
case "$OUT" in
  *"PASS  armed DAG set ($N_ARMED/$N_ARMED unpaused"*) check "true/false (anynonarray cast) is read as armed, not missing" 0 ;;
  *) check "true/false (anynonarray cast) is read as armed, not missing (got: $(printf '%s' "$OUT" | grep -m1 -E 'MISSING|DAG set'))" 1 ;;
esac
case "$OUT" in
  *MISSING*) check "no row is reported MISSING on the true/false spelling" 1 ;;
  *) check "no row is reported MISSING on the true/false spelling" 0 ;;
esac

# 5. catch-up runs: green, failed, still running, and one that pre-dates the arm
SC="$(scenario catchup-green)"
armed_rows $ARMED > "$SC/dag.txt"; : > "$SC/before.txt"
printf '\n' > "$SC/resp.1"
printf 'exec_report_s3_export scheduled__x success\n' > "$SC/resp.2"
run_arm catchup-green
case "$OUT" in
  *"PASS  arm catch-up run(s) green"*) check "a green catch-up run is reported PASS" 0 ;;
  *) check "a green catch-up run is reported PASS" 1 ;;
esac
case "$OUT" in
  *"NOTE: no catch-up run was minted for grocery_freshness airflow_metadata_maintenance"*)
    check "a scheduled-only DAG with no run is a NOTE, named" 0 ;;
  *) check "a scheduled-only DAG with no run is a NOTE, named (got: $(printf '%s' "$OUT" | grep -m1 NOTE))" 1 ;;
esac

SC="$(scenario catchup-all-three)"
armed_rows $ARMED > "$SC/dag.txt"; : > "$SC/before.txt"
printf '\n' > "$SC/resp.1"
printf 'grocery_freshness scheduled__f success\nairflow_metadata_maintenance scheduled__m success\nexec_report_s3_export scheduled__e success\n' > "$SC/resp.2"
run_arm catchup-all-three
case "$OUT" in
  *"PASS  arm catch-up run(s) green"*) check "all three catch-up runs green is PASS" 0 ;;
  *) check "all three catch-up runs green is PASS" 1 ;;
esac
case "$OUT" in
  *"no catch-up run was minted for"*) check "a complete arm mints no absence NOTE" 1 ;;
  *) check "a complete arm mints no absence NOTE" 0 ;;
esac

SC="$(scenario catchup-failed)"
armed_rows $ARMED > "$SC/dag.txt"; : > "$SC/before.txt"
printf 'grocery_freshness scheduled__y failed\n' > "$SC/resp.1"
run_arm catchup-failed
case "$FAILED" in
  *"arm catch-up runs ended failed"*) check "a failed catch-up run fails the phase" 0 ;;
  *) check "a failed catch-up run fails the phase (FAILED=$FAILED)" 1 ;;
esac

SC="$(scenario catchup-prior)"
armed_rows $ARMED > "$SC/dag.txt"
printf 'r999\n' > "$SC/before.txt"
printf 'exec_report_s3_export r999 success\n' > "$SC/resp.1"
printf 'exec_report_s3_export r999 success\n' > "$SC/resp.2"
ARM_GRACE_S=1 ARM_POLL_S=1 ARM_MAX_MIN=1
run_arm catchup-prior
case "$OUT" in
  *"NOTE: no catch-up run was minted"*) check "a run that pre-dates the arm is not counted as this phase's" 0 ;;
  *) check "a run that pre-dates the arm is not counted as this phase's" 1 ;;
esac

SC="$(scenario catchup-running)"
armed_rows $ARMED > "$SC/dag.txt"; : > "$SC/before.txt"
printf 'airflow_metadata_maintenance scheduled__z running\n' > "$SC/resp.1"
ARM_GRACE_S=1 ARM_POLL_S=30 ARM_MAX_MIN=1
run_arm catchup-running
case "$FAILED" in
  *"arm catch-up runs still in flight"*) check "a catch-up run that never ends fails the phase after ARM_MAX_MIN" 0 ;;
  *) check "a catch-up run that never ends fails the phase after ARM_MAX_MIN (FAILED=$FAILED)" 1 ;;
esac

echo
if [ "$FAILS" -eq 0 ]; then
  echo "ARMED-DAG TESTS: PASS ($CHECKS assertions)"
  exit 0
fi
echo "ARMED-DAG TESTS: FAIL ($FAILS of $CHECKS assertions)"
exit 1
