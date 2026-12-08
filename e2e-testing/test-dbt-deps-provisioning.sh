#!/usr/bin/env bash
# Offline + runtime test for start.sh's dbt-package provisioning (t_138e198c).
#
# WHAT IT PINS
#   `dbt deps` used to have exactly one caller, dbt-docs' entrypoint, and
#   dbt-docs mounts `airflow/dbt/grocery` ONLY. So a slot that had never run the
#   support domain had `airflow/dbt/support/dbt_packages/` absent, and the FIRST
#   support_dbt run died in check_source_freshness:
#
#       dbt found 3 package(s) specified in packages.yml, but only 0
#       package(s) installed in dbt_packages. Run "dbt deps" to install
#       package dependencies.
#
#   (measured on test/107, 2026-12-07 04:59Z, tree deployed from Gitea main
#   b40b334; repaired by hand there, which is not provisioning).
#
#   start.sh now provisions EVERY project under airflow/dbt/ that carries a
#   packages.yml, inside airflow-worker — the container whose DAG tasks run
#   dbt. The properties that matter, each of which a green `docker compose up`
#   would hide:
#
#     1. the project list is a GLOB over airflow/dbt/*/packages.yml, never a
#        list of names, so the next dbt project is provisioned the day it lands;
#     2. it runs in airflow-worker (the consumer), after airflow is up and
#        before dbt-docs — so it does not inherit dbt-docs' single-project mount
#        and survives start.sh 8b stopping dbt-docs on a uid mismatch;
#     3. the postcondition is ASSERTED: `dbt deps` exiting 0 with an empty
#        dbt_packages/ is exactly the shape of this defect, so the step counts
#        declared packages against installed directories and refuses to pass;
#     4. a failure goes through fail_stack, so it fails the boot (or is counted
#        under --continue-on-error) instead of leaving a slot that reads healthy;
#     5. installing into dbt_packages/ leaves `git status` clean for every
#        project, because the ignore rule is what lets provisioning be repeated.
#
#   Checks 1-8 read the shipped start.sh and the shipped .gitignore rules.
#   Checks 9-12 EXTRACT the provisioning functions from start.sh and run them
#   against a stub project tree with a stub `docker` on PATH, so the behaviour
#   (glob, container paths, count assertion, failure text) is measured rather
#   than asserted. Nothing is started, stopped or installed offline.
#
# usage: bash test-dbt-deps-provisioning.sh [--runtime] [path/to/data-lab]
#
#   --runtime  ALSO prove it on this slot: delete the chosen project's
#              dbt_packages/, run start.sh, assert it is repopulated and that
#              `dbt source freshness` exits 0 with no manual `docker exec`, then
#              stop.sh + start.sh again and assert it survives the cycle.
#              THIS DELETES a gitignored, regenerable directory on the slot —
#              it is printed before it happens, and start.sh recreates it.
set -uo pipefail

RUNTIME=0
ROOT=""
for arg in "$@"; do
    case "$arg" in
        --runtime) RUNTIME=1 ;;
        -h|--help)
            sed -n '2,50p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *) ROOT="$arg" ;;
    esac
done
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${ROOT:-$HERE/..}"
START="$ROOT/start.sh"
WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

FAILS=0; CHECKS=0
check() { # LABEL RC
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
contains() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 0 ;; *) check "$1" 1; echo "       want: $3" ;; esac
}
lacks() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 1; echo "       must not contain: $3" ;; *) check "$1" 0 ;; esac
}
# line_of FILE PATTERN -> 1-based line of the first literal match (0 if absent)
line_of() { grep -nF -- "$2" "$1" | head -1 | cut -d: -f1; }
# extract_fn FILE NAME -> the function's own body, from start.sh (shipped bytes)
extract_fn() {
    awk -v fn="$2" '$0 ~ ("^" fn "\\(\\)") { inb = 1 } inb { print } inb && /^}$/ { exit }' "$1"
}
# declared_packages PACKAGES_YML -> names, one per line
declared_packages() {
    sed -nE 's/^[[:space:]]*-[[:space:]]*package:[[:space:]]*//p' "$1" \
        | tr -d '"' | tr -d "'" | sed 's|.*/||'
}

echo "=== test-dbt-deps-provisioning: every dbt project is provisioned by start.sh ==="

[ -f "$START" ] || { echo "BAD: no start.sh at $START"; exit 1; }

# --- 1. the step exists, and where it sits ----------------------------------
echo
echo "--- 1. the provisioning step and its position ---"
L_AIRFLOW="$(line_of "$START" 'start_or_fail airflow build')"
L_STEP="$(line_of "$START" '--- dbt packages: every project under airflow/dbt/')"
L_DOCS="$(line_of "$START" 'start_or_fail dbt-docs')"
check "start.sh has the dbt-package provisioning step" "$([ -n "$L_STEP" ] && echo 0 || echo 1)"
check "  ...after airflow is up ($L_AIRFLOW < $L_STEP)" \
      "$([ -n "$L_AIRFLOW" ] && [ -n "$L_STEP" ] && [ "$L_AIRFLOW" -lt "$L_STEP" ] && echo 0 || echo 1)"
check "  ...before dbt-docs ($L_STEP < $L_DOCS)" \
      "$([ -n "$L_STEP" ] && [ -n "$L_DOCS" ] && [ "$L_STEP" -lt "$L_DOCS" ] && echo 0 || echo 1)"

# --- 2. the project list is a glob, not a name list -------------------------
echo
echo "--- 2. the project list is a GLOB over packages.yml ---"
LIST_FN="$(extract_fn "$START" dbt_projects_with_packages)"
PROV_FN="$(extract_fn "$START" provision_dbt_packages)"
check "dbt_projects_with_packages is defined" "$([ -n "$LIST_FN" ] && echo 0 || echo 1)"
contains "  ...it globs \$DBT_ROOT/*/packages.yml" "$LIST_FN" '*/packages.yml'
lacks "  ...and names no project" "$LIST_FN" 'grocery'
lacks "  ...and names no project" "$LIST_FN" 'support'
check "provision_dbt_packages is defined" "$([ -n "$PROV_FN" ] && echo 0 || echo 1)"
lacks "  ...and it does not hardcode a project either" "$PROV_FN" 'dbt/support'
lacks "  ...nor grocery" "$PROV_FN" 'dbt/grocery'

# --- 3. it runs in the container that runs dbt ------------------------------
echo
echo "--- 3. it runs inside airflow-worker ---"
contains "the deps call is 'docker exec airflow-worker dbt deps'" "$PROV_FN" \
         'docker exec airflow-worker dbt deps'
contains "  ...with --project-dir (no cd/quoting)" "$PROV_FN" '--project-dir "$DBT_ROOT_IN_CONTAINER/$proj"'
contains "  ...mapped from the host tree" "$(cat "$START")" 'DBT_ROOT_IN_CONTAINER="/opt/airflow/dbt"'
STEP_BLOCK="$(awk -v start="$L_STEP" 'NR >= start - 2 && NR <= start + 12' "$START")"
contains "the step waits for an exec-able worker first" "$STEP_BLOCK" 'wait_for_airflow_worker'
contains "  ...converges the tree modes before writing" "$STEP_BLOCK" 'converge_dbt_tree_modes'
contains "  ...and a deps failure reaches fail_stack" "$STEP_BLOCK" 'provision_dbt_packages || fail_stack'
contains "  ...as does an unexecutable worker" "$STEP_BLOCK" 'fail_stack "dbt deps (airflow-worker not exec-able)"'

# --- 4. the postcondition is asserted, not assumed --------------------------
echo
echo "--- 4. 'dbt deps' exit 0 is not trusted on its own ---"
contains "the step counts declared packages" "$PROV_FN" 'declared='
contains "  ...against installed directories" "$PROV_FN" '-mindepth 1 -maxdepth 1 -type d'
contains "  ...and names the consequence when they disagree" "$PROV_FN" 'after '\''dbt deps'\'' exited 0'

# --- 5. the ignore rules cover every project --------------------------------
echo
echo "--- 5. 'dbt_packages/' is ignored for every project (a clean git status) ---"
if git -C "$ROOT" rev-parse --git-dir >/dev/null 2>&1; then
    for pkg in "$ROOT"/airflow/dbt/*/packages.yml; do
        [ -f "$pkg" ] || continue
        proj="$(basename "$(dirname "$pkg")")"
        check "$proj/dbt_packages is git-ignored" \
              "$(git -C "$ROOT" check-ignore -q "airflow/dbt/$proj/dbt_packages/dbt_utils" && echo 0 || echo 1)"
    done
else
    echo "  skipped: $ROOT is not a git checkout — ignore rules unreadable here"
fi

# --- 6-8. behaviour against a stub tree and a stub docker -------------------
#
# STUB MODE: a fake STACKS tree with
#   alpha/  packages.yml  (2 packages)
#   beta/   packages.yml  (1 package)
#   gamma/  no packages.yml  <- must never be touched
# and a `docker` on PATH that answers `exec airflow-worker true`, records every
# `dbt deps` call, maps the container project dir back to the stub tree, and
# materialises dbt_packages/<name> for each declared package.
#
# The variables the extracted functions read are exported, so what runs here IS
# the shipped function body, not a re-typed copy.
make_stub_docker() { # MODE -> writes $WORK/bin/docker
    mkdir -p "$WORK/bin"
    cat > "$WORK/bin/docker" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  exec)
    shift
    [ "$1" = "airflow-worker" ] || { echo "stub docker: unexpected container $1" >&2; exit 2; }
    shift
    [ "$1" = "true" ] && exit 0
    # expect: dbt deps --no-use-colors --project-dir <cpath> --profiles-dir <dir>
    [ "$1" = "dbt" ] && [ "$2" = "deps" ] || { echo "stub docker: unexpected command $*" >&2; exit 2; }
    shift 2
    cpath=""
    while [ $# -gt 0 ]; do
        case "$1" in
          --project-dir) cpath="$2"; shift 2 ;;
          *) shift ;;
        esac
    done
    printf '%s\n' "$cpath" >> "$STUB_CALLS"
    case "${STUB_MODE:-ok}" in
      fail) echo "stub dbt: package hub unreachable" >&2; exit 1 ;;
      noop) exit 0 ;;
    esac
    proj="${cpath##*/}"
    host="$STUB_STACKS/airflow/dbt/$proj"
    mkdir -p "$host/dbt_packages"
    while IFS= read -r name; do
        [ -n "$name" ] || continue
        mkdir -p "$host/dbt_packages/$name"
    done < <(sed -nE 's/^[[:space:]]*-[[:space:]]*package:[[:space:]]*([^[:space:]]+).*/\1/p' "$host/packages.yml" | sed 's|.*/||')
    echo "stub dbt: installed into $cpath"
    exit 0
    ;;
  *) exit 2 ;;
esac
STUB
    chmod +x "$WORK/bin/docker"
}

build_stub_tree() {
    STUB="$WORK/stacks"
    rm -rf "$STUB/airflow/dbt"          # each mode starts from an unprovisioned tree
    mkdir -p "$STUB/airflow/dbt/alpha" "$STUB/airflow/dbt/beta" "$STUB/airflow/dbt/gamma"
    cat > "$STUB/airflow/dbt/alpha/packages.yml" <<'YML'
packages:
  - package: calogica/dbt_expectations
    version: [">=0.10.0", "<0.11.0"]
  - package: dbt-labs/dbt_utils
    version: [">=1.1.0", "<2.0.0"]
YML
    cat > "$STUB/airflow/dbt/beta/packages.yml" <<'YML'
packages:
  - package: calogica/dbt_date
    version: [">=0.10.0", "<0.11.0"]
YML
    printf 'name: gamma\n' > "$STUB/airflow/dbt/gamma/dbt_project.yml"
}

run_provision() { # MODE -> runs the shipped functions against the stub tree
    STUB_CALLS="$WORK/calls.$1"; : > "$STUB_CALLS"
    # Modes 'noop' and 'fail' are EXPECTED to make provision_dbt_packages exit
    # non-zero; the caller reads the rc, so the substitution must not abort the
    # run under an inherited `set -e`.
    if ( set -uo pipefail
      export DBT_ROOT="$WORK/stacks/airflow/dbt"
      export DBT_ROOT_IN_CONTAINER="/opt/airflow/dbt"
      export STUB_STACKS="$WORK/stacks" STUB_CALLS STUB_MODE="$1"
      export PATH="$WORK/bin:$PATH"
      eval "$(extract_fn "$START" dbt_projects_with_packages)"
      eval "$(extract_fn "$START" converge_dbt_tree_modes)"
      eval "$(extract_fn "$START" provision_dbt_packages)"
      provision_dbt_packages
    ) > "$WORK/out.$1" 2>&1; then
        return 0
    else
        return $?
    fi
}

echo
echo "--- 6. a stub tree is provisioned for every project that declares packages ---"
make_stub_docker
build_stub_tree
run_provision ok; RC=$?
OUT="$(cat "$WORK/out.ok")"
check "provisioning exits 0 when deps succeed" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
check "alpha/dbt_packages holds its 2 packages" \
      "$([ "$(find "$STUB/airflow/dbt/alpha/dbt_packages" -mindepth 1 -maxdepth 1 -type d | wc -l)" = 2 ] && echo 0 || echo 1)"
check "beta/dbt_packages holds its 1 package" \
      "$([ "$(find "$STUB/airflow/dbt/beta/dbt_packages" -mindepth 1 -maxdepth 1 -type d | wc -l)" = 1 ] && echo 0 || echo 1)"
check "gamma (no packages.yml) is never provisioned" \
      "$([ ! -e "$STUB/airflow/dbt/gamma/dbt_packages" ] && echo 0 || echo 1)"
check "exactly two 'dbt deps' calls were made" \
      "$([ "$(wc -l < "$WORK/calls.ok")" = 2 ] && echo 0 || echo 1)"
check "  ...with container project paths, not host paths" \
      "$(grep -Fxq '/opt/airflow/dbt/alpha' "$WORK/calls.ok" && grep -Fxq '/opt/airflow/dbt/beta' "$WORK/calls.ok" && echo 0 || echo 1)"
contains "the run says how many packages were installed" "$OUT" 'alpha: 2 package(s) installed'
contains "  ...for every project" "$OUT" 'beta: 1 package(s) installed'

echo
echo "--- 7. TEETH: 'dbt deps' exit 0 with nothing installed FAILS the step ---"
build_stub_tree
if run_provision noop; then RC=0; else RC=$?; fi
OUT="$(cat "$WORK/out.noop")"
check "an empty dbt_packages after exit 0 is a failure" "$([ "$RC" != 0 ] && echo 0 || echo 1)"
contains "  ...and the message names the real condition" "$OUT" "after 'dbt deps' exited 0"

echo
echo "--- 8. TEETH: a failing 'dbt deps' FAILS the step and names the remedy ---"
build_stub_tree
if run_provision fail; then RC=0; else RC=$?; fi
OUT="$(cat "$WORK/out.fail")"
check "a non-zero 'dbt deps' is a failure" "$([ "$RC" != 0 ] && echo 0 || echo 1)"
contains "  ...and it names the project" "$OUT" "'dbt deps' failed for airflow/dbt/alpha"
contains "  ...and gives the by-hand command" "$OUT" 'docker exec airflow-worker dbt deps --project-dir /opt/airflow/dbt/alpha'

# --- 9. runtime: the real slot ---------------------------------------------
if [ "$RUNTIME" = 0 ]; then
    echo
    echo "--- 9. runtime checks skipped (pass --runtime to prove them on this slot) ---"
else
    echo
    echo "--- 9. runtime: delete a project's dbt_packages and let start.sh rebuild it ---"
    [ -f "$ROOT/start.sh" ] || { echo "BAD: no start.sh at $ROOT"; exit 1; }
    for c in airflow-worker postgres; do
        running="$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null || true)"
        if ! grep -q true <<< "$running"; then
            echo "BAD: container $c is not running — runtime mode needs a live slot"; exit 1
        fi
    done
    PROJ=""
    for pkg in "$ROOT"/airflow/dbt/support/packages.yml "$ROOT"/airflow/dbt/*/packages.yml; do
        [ -f "$pkg" ] && { PROJ="$(dirname "$pkg")"; break; }
    done
    [ -n "$PROJ" ] || { echo "BAD: no dbt project declares packages.yml under $ROOT"; exit 1; }
    NAME="$(basename "$PROJ")"
    N="$(declared_packages "$PROJ/packages.yml" | wc -l | tr -d ' ')"
    echo "  project: $NAME ($N declared package(s))"
    echo "  DELETING $PROJ/dbt_packages (gitignored, regenerable — start.sh recreates it)"
    rm -rf -- "$PROJ/dbt_packages"
    check "  ...the directory is gone" "$([ ! -e "$PROJ/dbt_packages" ] && echo 0 || echo 1)"

    echo "  running: bash $ROOT/start.sh  (this is the acceptance path, not a re-typed one)"
    bash "$ROOT/start.sh" > "$WORK/start1.log" 2>&1; RC=$?
    check "  start.sh exits 0" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
    [ "$RC" = 0 ] || tail -30 "$WORK/start1.log"
    INST="$(find "$PROJ/dbt_packages" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l | tr -d ' ')"
    check "  $NAME/dbt_packages is populated ($INST/$N dirs)" \
          "$([ "$INST" = "$N" ] && echo 0 || echo 1)"
    contains "  ...by the shipped step" "$(cat "$WORK/start1.log")" "--- dbt packages: every project under airflow/dbt/"

    if [ "$NAME" = support ]; then
        echo "  running: dbt source freshness in the worker (no manual dbt deps)"
        docker exec airflow-worker bash -c \
            'cd /opt/airflow/dbt/support && dbt source freshness --profiles-dir /opt/airflow/dbt --no-use-colors' \
            > "$WORK/freshness.log" 2>&1; RC=$?
        check "  'dbt source freshness' exits 0" "$([ "$RC" = 0 ] && echo 0 || echo 1)"
        [ "$RC" = 0 ] || tail -20 "$WORK/freshness.log"
    else
        echo "  skipped: freshness needs the support project (found $NAME)"
    fi

    echo "  running: bash $ROOT/stop.sh && bash $ROOT/start.sh  (the cycle the card asks for)"
    bash "$ROOT/stop.sh" > "$WORK/stop.log" 2>&1; STOP_RC=$?
    bash "$ROOT/start.sh" > "$WORK/start2.log" 2>&1; RC=$?
    check "  stop.sh + start.sh round-trips (stop rc=$STOP_RC, start rc=$RC)" \
          "$([ "$RC" = 0 ] && echo 0 || echo 1)"
    [ "$RC" = 0 ] || tail -30 "$WORK/start2.log"
    INST="$(find "$PROJ/dbt_packages" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l | tr -d ' ')"
    check "  $NAME/dbt_packages still holds $N dirs after the cycle ($INST)" \
          "$([ "$INST" = "$N" ] && echo 0 || echo 1)"
fi

echo
if [ "$FAILS" -gt 0 ]; then
    echo "=== $FAILS of $CHECKS checks FAILED ==="
    exit 1
fi
echo "=== all $CHECKS checks passed ==="
