#!/usr/bin/env bash
# Acceptance test for the init.sh non-interactive-wipe guard (t_f4202b79).
#
# The bug this locks down: `confirm()` answered YES on empty input, so any
# non-interactive run of init.sh deleted _conf/ — which on CT106 dev destroyed a
# live 16 GB EDW. This test proves a non-interactive run now KEEPS existing data,
# and that the two documented escape hatches still work.
#
# Runs against a THROWAWAY tree, never a real stack: init.sh derives CONF from its
# own location, so the test copies init.sh into a temp dir and lets it seed there.
set -uo pipefail

SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/init.sh"
[ -f "$SRC" ] || { echo "FAIL: cannot find init.sh at $SRC"; exit 1; }

PASS=0; FAIL=0
ok()   { echo "  PASS  $1"; PASS=$((PASS+1)); }
bad()  { echo "  FAIL  $1"; FAIL=$((FAIL+1)); }

# Build an isolated tree that looks like a deployed slot: init.sh plus the
# _conf/ layout, so it runs far enough to reach the wipe decision. The sentinel
# files MUST live under $root/_conf/ — that is the directory init.sh decides
# about. (An earlier version of this test created $root/<stack> and wrote the
# sentinel to $root/_conf/..., so the sentinel never existed and every
# assertion below was vacuously true/false. It failed, which is why it is here.)
make_tree() {
    local root=$1
    mkdir -p "$root"/_conf \
             "$root"/_conf/postgres/data \
             "$root"/_conf/airflow \
             "$root"/superset \
             "$root"/reporting \
             "$root"/postgres \
             "$root"/dbt-docs \
             "$root"/homepage \
             "$root"/objectstore \
             "$root"/cloudbeaver/workspace/GlobalConfiguration/.dbeaver \
             "$root"/dockhand \
             "$root"/airflow/{logs,config,plugins,data}
    cp "$SRC" "$root/init.sh"
    chmod +x "$root/init.sh"
    # marker files that must survive a non-interactive run
    echo "SENTINEL" > "$root/_conf/postgres/data/SENTINEL_DO_NOT_DELETE"
    echo "SENTINEL" > "$root/_conf/airflow/SENTINEL_DO_NOT_DELETE"
    # init.sh `set -e`s and copies seed files that do not exist in a bare tree;
    # stub them so the run reaches the wipe decision instead of dying at a `cp`.
    for f in superset_config.py setup.py _superset_query_context.py \
             _superset_chart_params.py _superset_dataset_metadata.py \
             _superset_registry.py verify_registry_coverage.py \
             create_missing_dashboards.py create_grocery_ops_dashboard.py \
             create_data_quality_dashboard.py _superset_freshness_clock.py \
             create_pipeline_health_dashboard.py; do
        [ -f "$root/superset/$f" ] || echo "# stub" > "$root/superset/$f"
    done
    # The reporting registry is the contract the coverage gate reads, and
    # init.sh copies it into _conf/reporting/ — a bare tree without it would
    # die at that `cp` under `set -e` (t_0f626849).
    [ -f "$root/reporting/registry.yml" ] || \
        printf 'dashboards:\n- domain: stub\n  dashboard_title: "Stub"\n  datasets_used: []\n' \
        > "$root/reporting/registry.yml"
    [ -f "$root/dbt-docs/profiles.yml" ] || echo "# stub" > "$root/dbt-docs/profiles.yml"
}

# A sentinel existing is a precondition of every test; assert it loudly rather
# than letting a broken harness produce a confident wrong answer.
sent_present() { [ -f "$1/_conf/postgres/data/SENTINEL_DO_NOT_DELETE" ]; }

echo "=== bash syntax check ==="
if bash -n "$SRC" 2>/dev/null; then ok "init.sh parses"; else bad "init.sh has a syntax error"; fi

echo
echo "=== TEST 1: non-interactive run KEEPS a populated _conf/ (the regression) ==="
T1=$(mktemp -d); make_tree "$T1"
if sent_present "$T1"; then
    ok "harness precondition: sentinel exists before the run"
else
    bad "HARNESS BROKEN: sentinel was never created - results would be meaningless"
    exit 1
fi
# stdin closed = exactly what CI / an agent / `init.sh < /dev/null` looks like
( cd "$T1" && bash ./init.sh </dev/null >"$T1/out.log" 2>"$T1/err.log" )
RC1=$?
if [ -f "$T1/_conf/postgres/data/SENTINEL_DO_NOT_DELETE" ]; then
    ok "postgres sentinel survived a non-interactive init.sh"
else
    bad "postgres sentinel was DELETED — the wipe guard is not working"
fi
if [ -f "$T1/_conf/airflow/SENTINEL_DO_NOT_DELETE" ]; then
    ok "airflow sentinel survived a non-interactive init.sh"
else
    bad "airflow sentinel was DELETED"
fi
if grep -qi "REFUSING\|not a TTY" "$T1/err.log" 2>/dev/null; then
    ok "it explained WHY it refused (stderr)"
else
    bad "it did not explain the refusal on stderr"
    echo "    --- stderr ---"; sed 's/^/    /' "$T1/err.log" | head -10
fi
echo "    (exit code $RC1)"

echo
echo "=== TEST 2: explicit --wipe still wipes (the escape hatch works) ==="
T2=$(mktemp -d); make_tree "$T2"
( cd "$T2" && bash ./init.sh --wipe </dev/null >"$T2/out.log" 2>&1 )
if [ -f "$T2/_conf/postgres/data/SENTINEL_DO_NOT_DELETE" ]; then
    bad "--wipe did NOT delete the sentinel — the flag is not wired up"
else
    ok "--wipe deleted the sentinel as documented"
fi
if grep -q "Removed: " "$T2/out.log" 2>/dev/null; then
    ok "--wipe reported what it removed"
else
    bad "--wipe did not report removals"
fi

echo
echo "=== TEST 3: --help does not seed or wipe anything ==="
T3=$(mktemp -d); make_tree "$T3"
( cd "$T3" && bash ./init.sh --help </dev/null >"$T3/out.log" 2>&1 )
if grep -q "Usage: init.sh" "$T3/out.log" 2>/dev/null; then
    ok "--help printed usage"
else
    bad "--help printed no usage"
fi
if [ -f "$T3/_conf/postgres/data/SENTINEL_DO_NOT_DELETE" ]; then
    ok "--help left _conf/ untouched"
else
    bad "--help deleted data"
fi

echo
echo "=== TEST 4: interactive 'n' still keeps (existing behaviour preserved) ==="
T4=$(mktemp -d); make_tree "$T4"
# A TTY that answers "n". `script` gives the prompt a real terminal.
if command -v script >/dev/null 2>&1; then
    ( cd "$T4" && printf 'n\n' | script -qec "bash ./init.sh" /dev/null >"$T4/out.log" 2>&1 )
    if [ -f "$T4/_conf/postgres/data/SENTINEL_DO_NOT_DELETE" ]; then
        ok "answering 'n' at a TTY kept the sentinel"
    else
        bad "answering 'n' at a TTY still deleted the sentinel"
    fi
else
    echo "  SKIP  no 'script' command available to allocate a TTY"
fi

rm -rf "$T1" "$T2" "$T3" "$T4"

echo
echo "=== summary ==="
echo "  PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ] || exit 1
echo "  init.sh will not wipe a populated _conf/ without a human or --wipe."