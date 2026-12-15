#!/usr/bin/env bash
# Offline tests for the Superset provisioning path (t_0f626849).
#
# There used to be TWO writers for the same dashboards — the scripted seed
# (setup.py + create_*.py, chained by the superset-setup service) and a
# hand-exported `superset/dashboards/verisim_grocery_dashboards.zip` that
# install.sh imported with overwrite=true — and this file used to test the
# import. The zip is gone; the seed is the only writer, and this file now tests
# what replaced it:
#
#   1. install.sh --dashboards-only WAITS for the marts and DEFERS loudly when
#      they are absent. The import needed that gate before (a dataset with no
#      table behind it registers, answers 200, and renders an empty tile); the
#      seed needs it more, because it is now the ONLY thing that creates
#      dashboards;
#   2. it then runs superset-setup — the one provisioning path — rather than
#      importing an artifact;
#   3. it runs the registry coverage gate, and a red gate fails the re-run
#      (DASH_STRICT=0 downgrades that to a warning);
#   4. the repo has no dashboard bundle left to drift from the seed, and
#      install.sh retains no import machinery;
#   5. every pie / big_number chart the seed writes carries the SINGULAR
#      `metric`. That shape renders "Unexpected error" forever while every API
#      and DB gate stays green, and the rule is now enforced by the seed alone
#      (the offline bundle repair that used to double-guard it is deleted with
#      the bundle).
#   6. the registry reader REFUSES an EMPTY contract. `dashboards: []` satisfies
#      both directions of the coverage gate trivially, so an empty registry used
#      to report OK and exit 0 over a live instance.
#   7. a TIME-SERIES viz is never seeded onto a dataset with no temporal column.
#      Such a chart answers 200 on /api/v1/chart/data and 400 on the legacy
#      /superset/explore_json/ endpoint the browser uses, so every gate stays
#      green while the tile renders "Unexpected error" (t_13f7778b). The rule has
#      one owner (`superset/_superset_chart_params.resolve_viz_type`) and every
#      seed writer applies it — asserted structurally AND behaviourally below.
#
#   bash e2e-testing/test-superset-provisioning.sh
#   INSTALL_SH=/path/to/install.sh bash e2e-testing/test-superset-provisioning.sh
#
# Knobs are STUB_-prefixed because install.sh owns generically-named variables
# (INSTALL_DIR, DASH_WAIT, ...) and would overwrite a bare SCENARIO.
set -uo pipefail
H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="${INSTALL_SH:-$(cd "$H/.." && pwd)/install.sh}"
ROOT="$(cd "$H/.." && pwd)"
WORK="$H/logs/superset-provisioning"
rm -rf "$WORK"
mkdir -p "$WORK/tree/superset/dashboards" "$WORK/empty"
ZIP="$WORK/tree/superset/dashboards/verisim_grocery_dashboards.zip"
export STUB_ZIP="$ZIP"
export STUB_SEED_STATE="$WORK/seed-state"
export STUB_SEED_LOG="$WORK/seed-calls.jsonl"
export STUB_REGISTRY_STATE="$WORK/registry-state"
export PATH="$H/bin-provisioning:$PATH"

[ -f "$SRC" ] || { echo "install.sh not found at $SRC"; exit 1; }

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS + 1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL + 1)); }
contains() { if grep -qF -- "$3" <<< "$2"; then ok "$1: $3"; else bad "$1: missing '$3'"; fi; }
absent()  { if grep -qF -- "$3" <<< "$2"; then bad "$1: should not say '$3'"; else ok "$1: no '$3'"; fi; }
rc_is() { if [ "$2" = "$3" ]; then ok "$1: exit $2"; else bad "$1: exit $2 (want $3)"; fi; }

# The seed is launched by compose, and superset_dashboards() refuses to run
# without this file (naming it rather than silently doing nothing), so the
# fixture has to provide one.
printf 'services:\n  superset-setup:\n    image: apache/superset:4.1.2\n' \
  > "$WORK/tree/superset/compose.yaml"

# verify_superset() also runs superset/verify_dataset_metadata.sh, a live-EDW
# check this off-host fixture cannot satisfy. Stub it so the script's presence
# and exit code are exercised without a real EDW.
printf '#!/usr/bin/env bash\necho "  (stub) dataset column metadata check"\nexit 0\n' \
  > "$WORK/tree/superset/verify_dataset_metadata.sh"
chmod +x "$WORK/tree/superset/verify_dataset_metadata.sh"
# verify_registry_coverage() runs the gate inside the superset container; stub it
# so the CALL is asserted without needing a live stack.
printf '#!/usr/bin/env python3\nprint("registry coverage: 6 dashboard(s), 23 pairs")\n' \
  > "$WORK/tree/superset/verify_registry_coverage.py"
printf '#!/usr/bin/env python3\nprint("stub")\n' \
  > "$WORK/tree/superset/_superset_registry.py"
mkdir -p "$WORK/tree/reporting"
# A ONE-entry registry, not `dashboards: []`: an empty list is now a contract the
# real reader refuses (see the vacuity control below), so the fixture must not
# model a state the shipped gate treats as unreadable.
printf 'dashboards:\n- domain: stub\n  dashboard_title: "Stub"\n  datasets_used: [mart_stub]\n' \
  > "$WORK/tree/reporting/registry.yml"
chmod +x "$H/bin-provisioning/docker" "$H/bin-provisioning/curl" 2>/dev/null

run_case() { # name expected_rc install_dir [extra VAR=VAL ...]
  local name="$1" want="$2" dir="$3"
  shift 3
  local scenario="$name"
  case "$name" in
    *-lenient) scenario="${name%-lenient}" ;;
    seed-again) scenario="seed" ;;
  esac
  local out rc
  # Most cases here EXPECT the shipped installer to exit non-zero (a refusal is
  # a verdict, and the rc is what `rc_is` reads). An assignment would adopt that
  # status and abort the run under an inherited `set -e`.
  if out="$(env STUB_SCENARIO="$scenario" STUB_ZIP="$ZIP" STUB_SEED_LOG="$STUB_SEED_LOG" \
        STUB_SEED_STATE="$STUB_SEED_STATE" STUB_REGISTRY_STATE="$STUB_REGISTRY_STATE" \
        DASH_WAIT=0 INSTALL_DIR="$dir" "$@" bash "$SRC" --dashboards-only 2>&1)"; then
    rc=0
  else
    rc=$?
  fi
  printf '%s\n' "$out" > "$WORK/out.$name"
  echo "--- $name (exit $rc) ---"
  printf '%s\n' "$out" | sed 's/^/    /'
  rc_is "$name" "$rc" "$want"
  CASE_OUT="$out"
}

echo "== fixture: synthetic bundle present but MUST NEVER be read =="
# The zip in DASH_DIR is a TRAP: if install.sh still looks for bundles, it will
# find this and the "retire the zip" assertions below become false negatives.
cat > "$WORK/mkbundle.py" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_DEFLATED) as z:
    z.writestr("dashboard_export/metadata.yaml", "version: 1.0.0\n")
    z.writestr("dashboard_export/charts/Should_Not_Be_Imported_1.yaml",
               "slice_name: Should Not Be Imported\n")
print("  built the trap bundle %s" % sys.argv[1])
PY
python3 "$WORK/mkbundle.py" "$ZIP"
[ -f "$ZIP" ] && ok "the trap bundle exists" || bad "trap bundle missing"

echo
echo "== marts present: runs the seed, then the gates, exit 0 =="
rm -f "$STUB_SEED_STATE" "$STUB_REGISTRY_STATE"
run_case seed 0 "$WORK/tree"
contains seed "$CASE_OUT" "marts ready:"
contains seed "$CASE_OUT" "running the scripted seed (superset-setup)"
contains seed "$CASE_OUT" "scripted seed complete"
# install.sh indents the gate's own output by 8 spaces (it prefixes each line),
# so match the content, not the column.
contains seed "$CASE_OUT" "registry coverage: 7 dashboard(s), 26 declared"
contains seed "$CASE_OUT" "dashboards-only complete."

echo
echo "== the trap bundle is never touched: no import path survives =="
absent seed "$CASE_OUT" "Should_Not_Be_Imported"
absent seed "$CASE_OUT" "imported "
absent seed "$CASE_OUT" "overwrite=true"
absent seed "$CASE_OUT" "/api/v1/dashboard/import/"
for needle in "Should_Not_Be_Imported" "dashboard/import" "overwrite=true"; do
  if grep -qF -- "$needle" "$STUB_SEED_LOG" 2>/dev/null; then
    bad "the run called the API with: $needle"
  else
    ok "no API call carried: $needle"
  fi
done

echo
echo "== the seed service is started by compose, and waited on =="
contains seed "$CASE_OUT" "superset-setup"
for needle in 'compose' 'up' '-d' '--force-recreate' 'superset-setup'; do
  if grep -qF -- "$needle" "$STUB_SEED_LOG"; then ok "compose call carries $needle"; else bad "compose call missing $needle"; fi
done

echo
echo "== ...and a second run is a no-op (the seed is idempotent) =="
run_case seed-again 0 "$WORK/tree"
contains seed-again "$CASE_OUT" "scripted seed complete"

echo
echo "== the seed fails: exit 1, its ✗ lines surfaced =="
run_case seedfail 1 "$WORK/tree"
contains seedfail "$CASE_OUT" "the scripted seed did not complete cleanly"
contains seedfail "$CASE_OUT" "Superset dashboards incomplete"

echo
echo "== the registry gate fails: exit 1, and the reason is printed =="
run_case regfail 1 "$WORK/tree"
contains regfail "$CASE_OUT" "registry mart(s) back NO chart"
contains regfail "$CASE_OUT" "Superset dashboards incomplete"

echo
echo "== DASH_STRICT=0: the same failures are warnings, exit 0 =="
run_case seedfail-lenient 0 "$WORK/tree" DASH_STRICT=0
contains seedfail-lenient "$CASE_OUT" "the scripted seed did not complete cleanly"
contains seedfail-lenient "$CASE_OUT" "DASH_STRICT=0, so this run still exits 0"
contains seedfail-lenient "$CASE_OUT" "dashboards-only complete."

echo
echo "== postgres down: exit 0, says so, claims nothing =="
run_case nopg 0 "$WORK/tree"
contains nopg "$CASE_OUT" "postgres is not running"
absent nopg "$CASE_OUT" "running the scripted seed"

echo
echo "== Superset unhealthy: exit 0, says so, claims nothing =="
run_case nohealth 0 "$WORK/tree"
contains nohealth "$CASE_OUT" "Superset not healthy"
absent nohealth "$CASE_OUT" "running the scripted seed"

echo
echo "== transform mid-flight: exit 0, deferred, never claims a seed =="
run_case deferred 0 "$WORK/tree"
contains deferred "$CASE_OUT" "deferred: seeding now would ship charts"
contains deferred "$CASE_OUT" "install.sh --dashboards-only"
absent deferred "$CASE_OUT" "running the scripted seed"

echo
echo "== no mart schema at all (cold EDW): exit 0, deferred =="
run_case nomart 0 "$WORK/tree"
contains nomart "$CASE_OUT" "deferred: seeding now would ship charts"

echo
echo "== marts present, a registry mart missing: exit 0, named =="
run_case missingmart 0 "$WORK/tree"
contains missingmart "$CASE_OUT" "marts still missing after 0s: mart_daily_revenue"
contains missingmart "$CASE_OUT" "deferred: seeding now would ship charts"

echo
echo "== the repo ships NO dashboard bundle to drift from the seed =="
if compgen -G "$ROOT/superset/dashboards/*.zip" >/dev/null 2>&1; then
  bad "$ROOT/superset/dashboards still contains a .zip bundle"
  ls "$ROOT/superset/dashboards"/*.zip
else
  ok "superset/dashboards holds no .zip"
fi

echo
echo "== install.sh keeps no zip-import machinery =="
for dead in zipquery check_zip_landed import_dashboards sup_uuid_list \
            retire_dashboards reconcile_dashboard_links \
            prune_superseded_charts report_import_body; do
  if grep -qE "^${dead}\(\)" "$SRC"; then bad "install.sh still defines ${dead}()"; else ok "${dead}() is gone"; fi
done
absent "install.sh" "$(cat "$SRC")" "DASH_DIR"

echo
echo "== the registry gate is wired into install.sh, verify_seed.sh and full-cycle =="
grep -qF 'verify_registry_coverage' "$SRC" \
  && ok "install.sh runs the registry coverage gate" || bad "install.sh does not run the gate"
grep -qF 'verify_registry_coverage' "$ROOT/superset/verify_seed.sh" \
  && ok "verify_seed.sh runs the gate" || bad "verify_seed.sh does not run the gate"
grep -qF 'registry<->dashboard coverage' "$ROOT/e2e-testing/full-cycle.sh" \
  && ok "full-cycle.sh reports the phase" || bad "full-cycle.sh has no coverage phase"
grep -qF '_superset_registry.py' "$ROOT/init.sh" \
  && ok "init.sh copies the registry reader into _conf" || bad "init.sh does not copy it"
grep -qF 'reporting/registry.yml' "$ROOT/init.sh" \
  && ok "init.sh copies the registry itself" || bad "init.sh does not copy the registry"
grep -qF '${CONF}/reporting:/app/reporting' "$ROOT/superset/compose.yaml" \
  && ok "the container can read the registry" || bad "no registry mount in compose"

echo
echo "== the coverage gate REFUSES an empty contract (shipped file, --registry-only) =="
# Vacuity control. `dashboards: []` satisfies BOTH directions of the gate
# trivially — there is no dashboard to look for and no mart to compare — so an
# empty registry used to print "registry coverage: 0 dashboard(s), 0 declared
# pairs / OK" and exit 0 over an instance with 12 dashboards. A contract gate
# that passes on an empty contract is the one failure mode it exists to prevent,
# so the reader must refuse it. This runs the SHIPPED gate over the SHIPPED
# registry with no database and no stub.
PY=""
for c in python3 python; do command -v "$c" >/dev/null 2>&1 && { PY="$c"; break; }; done
if [ -z "$PY" ]; then
  echo "  SKIP  no python on PATH (the gate itself needs one)"
else
  gate_out() { "$PY" "$ROOT/superset/verify_registry_coverage.py" \
                 --registry-only --registry "$1" 2>&1; }
  if out="$(gate_out "$ROOT/reporting/registry.yml")"; then rc=0; else rc=$?; fi
  if [ "$rc" -ne 0 ] && grep -q "PyYAML is required" <<< "$out"; then
    echo "  SKIP  PyYAML is not installed here (the gate refuses to run without it)"
  else
    rc_is registry-real "$rc" 0
    contains registry-real "$out" "registry resolves and every entry carries the fields"
    absent registry-real "$out" "declares NO dashboards"

    printf 'dashboards: []\n' > "$WORK/registry-empty.yml"
    if out="$(gate_out "$WORK/registry-empty.yml")"; then rc=0; else rc=$?; fi
    rc_is registry-empty "$rc" 1
    contains registry-empty "$out" "declares NO dashboards"

    # A truncated file usually loses the whole list rather than emptying it.
    printf 'dashboards:\n' > "$WORK/registry-null.yml"
    if out="$(gate_out "$WORK/registry-null.yml")"; then rc=0; else rc=$?; fi
    rc_is registry-null "$rc" 1
    contains registry-null "$out" "has no top-level"

    printf '# a stub tree that lost its contract\n' > "$WORK/registry-nokey.yml"
    if out="$(gate_out "$WORK/registry-nokey.yml")"; then rc=0; else rc=$?; fi
    rc_is registry-nokey "$rc" 1
    contains registry-nokey "$out" "has no top-level"
  fi
fi


echo
echo "== the singular-metric rule is enforced by the seed alone now =="
# One place must own it. The offline bundle repair that used to share it is
# deleted with the bundle, so the seed is the only writer left.
grep -qF 'normalise_metric_params' "$ROOT/superset/create_grocery_ops_dashboard.py" \
  && ok "the grocery-ops seed applies the rule" || bad "the seed does not apply the rule"
grep -qF 'from _superset_chart_params import' "$ROOT/superset/create_grocery_ops_dashboard.py" \
  && ok "the seed imports the shared rule" || bad "the seed normalises inline"
for gone in superset/dashboards/normalise_chart_metrics.py \
            e2e-testing/lib/bundle_metrics.py; do
  [ -f "$ROOT/$gone" ] && bad "$gone still exists (the bundle repair should be gone)" \
                        || ok "$gone is gone"
done

echo
echo "== a time-series viz is never seeded onto a dataset with no temporal column =="
# `superset/_superset_chart_params.py` rule 2. The browser loads a dashboard tile
# through the LEGACY /superset/explore_json/ endpoint, which answers 400
# "Datetime column not provided as part of table configuration" for a `bar` chart
# whose dataset has no temporal column — while /api/v1/chart/data answers 200 with
# rows for the same saved chart, so the chart-data gate, the DB counts and the
# seed's own checkmark all stay green and the tile renders "Unexpected error"
# (pr-1/140, slice 54 "Pick Accuracy (Fill Rate %)", t_13f7778b).
#
# The rule has ONE owner and every writer applies it. The behavioural half uses
# the module directly, so a future edit that "simplifies" the substitution is red
# here rather than on a dashboard nobody opened.
for writer in create_missing_dashboards create_grocery_ops_dashboard \
              create_data_quality_dashboard create_support_ops_dashboard \
              create_pipeline_health_dashboard; do
  grep -qF 'resolve_viz_type(' "$ROOT/superset/$writer.py" \
    && ok "$writer applies the dateless-viz rule" \
    || bad "$writer does not apply the dateless-viz rule"
done
if grep -q 'NON_TIME_VIZ = {' "$ROOT"/superset/create_*.py 2>/dev/null; then
  bad "a seed script still keeps its own NON_TIME_VIZ copy (the list must have one owner)"
else
  ok "the viz list has one owner"
fi
python3 - "$ROOT/superset" > "$WORK/viz-rule.out" 2>&1 <<'PY'
import contextlib
import io
import sys

sys.path.insert(0, sys.argv[1])
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    from _superset_chart_params import (
        DATELESS_VIZ_FALLBACK,
        NON_TIME_VIZ,
        resolve_viz_type,
    )
    cases = [
        # (viz requested, dataset main_dttm_col, expected)
        ("bar", None, DATELESS_VIZ_FALLBACK),          # the measured defect
        ("echarts_timeseries_line", None, DATELESS_VIZ_FALLBACK),
        ("echarts_timeseries_bar", "", DATELESS_VIZ_FALLBACK),  # empty string is not a column
        ("bar", "report_date", "bar"),                 # dated: untouched
        ("line", "order_date", "line"),
        ("pie", None, "pie"),                          # non-time: untouched
        ("dist_bar", None, "dist_bar"),
        ("table", None, "table"),
    ]
    bad = []
    for viz, dttm, want in cases:
        got = resolve_viz_type(viz, dttm, "probe")
        if got != want:
            bad.append(f"{viz!r} on main_dttm_col={dttm!r} -> {got!r}, want {want!r}")
    if DATELESS_VIZ_FALLBACK not in NON_TIME_VIZ:
        bad.append(f"the substitute {DATELESS_VIZ_FALLBACK!r} is itself a time-series viz")
if bad:
    print("FAIL " + "; ".join(bad))
else:
    print(f"OK {len(cases)} case(s); substitute is {DATELESS_VIZ_FALLBACK!r}")
PY
if grep -qE '^OK ' "$WORK/viz-rule.out"; then
  ok "resolve_viz_type: $(sed -n 's/^OK //p' "$WORK/viz-rule.out")"
else
  bad "resolve_viz_type: $(sed -n 's/^FAIL //p' "$WORK/viz-rule.out")"
fi
# The tile this card fixed, pinned by name: `bar` on this mart is the defect.
grep -qF '"key": "mart_fulfillment_pick_accuracy"' "$ROOT/superset/create_missing_dashboards.py" \
  && ok "the Pick Accuracy tile is still declared" \
  || bad "the Pick Accuracy tile disappeared from the seed"
if python3 - "$ROOT/superset/create_missing_dashboards.py" <<'PY'
import ast
import sys

tree = ast.parse(open(sys.argv[1]).read())
for node in ast.walk(tree):
    if not isinstance(node, ast.Dict):
        continue
    fields = {}
    for k, v in zip(node.keys, node.values):
        if isinstance(k, ast.Constant) and k.value in ("key", "viz") and isinstance(v, ast.Constant):
            fields[k.value] = v.value
    if fields.get("key") == "mart_fulfillment_pick_accuracy":
        if fields.get("viz") == "bar":
            sys.exit(1)
        sys.exit(0)
sys.exit(2)  # not found
PY
then
  ok "the Pick Accuracy tile does not use the time-series 'bar' viz"
else
  bad "the Pick Accuracy tile still uses 'bar' on a mart with no date column"
fi

echo
echo "test-superset-provisioning.sh: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ] || exit 1