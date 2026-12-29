#!/usr/bin/env bash
# =============================================================================
# ci/tests/test_check_conf_drift.sh — the seeded-set contract, replayed hermetically.
#
#   bash ci/tests/test_check_conf_drift.sh
#
# No Docker, no guest, no network. A temp directory holds a fixture repo (a copy of
# init.sh, scripts/check-conf-drift.sh, and one placeholder per file the REAL
# manifest names) plus its own _conf/, so every case runs the shipped code.
#
# What is under test is the rule recorded in kanban t_c469e624: the stack does not
# read the tree, it reads COPIES in _conf/, therefore "the tree is at main" does not
# mean "the stack is running main" — and something has to say so without being asked.
#
#   manifest     --seed-manifest prints the set and writes nothing
#   seed         --seed-only seeds exactly that set, and nothing else
#   destination  the copies land where compose actually mounts them (pinned below)
#   in-step      the drift check exits 0 on a freshly seeded slot
#   never-seeded a missing _conf copy is STALE by name
#   differs      a changed tree file is STALE by name, with the repair named
#   glob         a homepage/*.yaml change is reported under its own name
#   repair       --seed-only clears the drift, byte-for-byte
#   no-wipe      --seed-only --wipe still never deletes _conf data, and never prompts
#   quiet        --quiet prints nothing when in step
#   cannot-ask   no init.sh -> exit 2, never a green "in step"
#
# The assertions are on _conf/ and on exit codes, not on the scripts' wording alone:
# "re-seeded" has to mean the bytes on the slot changed.
# =============================================================================
set -uo pipefail

H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DATA_LAB_ROOT:-$(cd "$H/../.." && pwd)}"
INIT="$ROOT/init.sh"
CHK="$ROOT/scripts/check-conf-drift.sh"

[ -f "$INIT" ] || { echo "not found: $INIT"; exit 1; }
[ -f "$CHK" ]  || { echo "not found: $CHK"; exit 1; }

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS+1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL+1)); }
expect_rc()  { if [ "$2" = "$3" ]; then ok "$1: exit $2"; else bad "$1: exit $2 (wanted $3)"; fi; }
expect_has() { if grep -qF -- "$3" "$2"; then ok "$1: says '$3'"; else bad "$1: output has no '$3'"; fi; }
expect_not() { if grep -qF -- "$3" "$2"; then bad "$1: output unexpectedly has '$3'"; else ok "$1: does not say '$3'"; fi; }
expect_file(){ if [ -e "$2" ]; then ok "$1: $2 exists"; else bad "$1: $2 does not exist"; fi; }
expect_nofile(){ if [ -e "$2" ]; then bad "$1: $2 exists (should not)"; else ok "$1: nothing at $2"; fi; }
expect_eq()  { if [ "$2" = "$3" ]; then ok "$1: $3"; else bad "$1: got '$2' (wanted '$3')"; fi; }
expect_same(){ if cmp -s "$2" "$3"; then ok "$1: byte-identical"; else bad "$1: $2 and $3 differ"; fi; }

TMP="$(mktemp -d "${TMPDIR:-/tmp}/conf-drift.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT
FIX="$TMP/repo"
OUT="$TMP/out"

# --- the fixture: the shipped scripts, and one placeholder per seeded source ---
mkdir -p "$FIX/scripts"
cp "$INIT" "$FIX/init.sh"
cp "$CHK"  "$FIX/scripts/check-conf-drift.sh"
REAL_MANIFEST="$(bash "$ROOT/init.sh" --seed-manifest)"
[ -n "$REAL_MANIFEST" ] || { echo "the real init.sh --seed-manifest printed nothing"; exit 1; }
while IFS=$'\t' read -r SRC _; do
    [ -n "${SRC:-}" ] || continue
    mkdir -p "$FIX/$(dirname "$SRC")"
    case "$SRC" in
        # The rendered seed is real JSON in the tree, and the render step parses
        # it: a placeholder would only exercise the degraded path. Copy the
        # shipped file so the fixture tests what a host actually seeds.
        cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json)
            cp "$ROOT/$SRC" "$FIX/$SRC" ;;
        *)  printf 'v1 of %s\n' "$SRC" > "$FIX/$SRC" ;;
    esac
done <<< "$REAL_MANIFEST"
# This host's EDW credential, as install.sh would have written it. Only the
# rendered seed reads it, and it is what makes "rendered, not copied" testable.
FIXTURE_PW='conf-drift-fixture-pw-0001'
printf 'POSTGRES_USER=postgres\nPOSTGRES_PASSWORD=%s\n' "$FIXTURE_PW" > "$FIX/global.env"

# The paths the containers actually mount. Pinned here on purpose: the manifest and
# the drift check share one list, so they agree with each other by construction —
# these four say the list also agrees with compose.yaml (superset/compose.yaml
# mounts ${CONF}/superset, homepage/compose.yaml ${CONF}/homepage, cloudbeaver
# ${CONF}/cloudbeaver/workspace). A dest renamed in that list lands the file
# somewhere no container reads, and this is what fails.
EXPECTED=(
    "superset/superset_config.py"
    "superset/setup.py"
    "homepage/services.yaml"
    "cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
)

run_init() { set +e; bash "$FIX/init.sh" "$@" < /dev/null > "$OUT" 2>&1; RC=$?; set -e; }
run_chk()  { set +e; bash "$FIX/scripts/check-conf-drift.sh" "$@" > "$OUT" 2>&1; RC=$?; set -e; }

# --- 1. the manifest: pairs only, and it writes nothing ----------------------
echo "== manifest: the seeded set, printed without touching _conf/"
rm -rf "$FIX/_conf"
run_init --seed-manifest
expect_rc "manifest" "$RC" 0
expect_nofile "manifest" "$FIX/_conf"
LINECOUNT="$(grep -c $'\t' "$OUT")"
expect_eq "manifest: every line is a source<TAB>dest pair" \
  "$(wc -l < "$OUT" | tr -d ' ')" "$LINECOUNT"
expect_has "manifest" "$OUT" $'cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json\tcloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json'
for d in "${EXPECTED[@]}"; do
    if cut -f2 "$OUT" | grep -qxF "$d"; then ok "manifest: names _conf/$d"; else bad "manifest: does not name _conf/$d"; fi
done
# The homepage glob is expanded to real names, not left as 'config/*'.
expect_has "manifest" "$OUT" $'homepage/config/services.yaml\thomepage/services.yaml'
expect_not "manifest" "$OUT" $'homepage/config/*\t'

# --- 2. a first seed lands the set where compose mounts it -------------------
echo "== seed: --seed-only populates _conf/ with the set, and nothing else"
run_init --seed-only
expect_rc "seed" "$RC" 0
for d in "${EXPECTED[@]}"; do
    expect_file "seed" "$FIX/_conf/$d"
done
expect_same "seed: superset_config.py is the tree's copy" \
  "$FIX/superset/superset_config.py" "$FIX/_conf/superset/superset_config.py"
# A seed is not an init: no runtime directories, no data dirs, no TLS, no dbt.
expect_nofile "seed: no runtime dirs" "$FIX/_conf/postgres"
expect_nofile "seed: no airflow runtime dirs" "$FIX/_conf/airflow"
expect_nofile "seed: no dockhand dir" "$FIX/_conf/dockhand"
expect_not "seed" "$OUT" "Issuing Postgres TLS certificate"
expect_not "seed" "$OUT" "Restoring dbt file modes"

# --- 3. a freshly seeded slot is in step -------------------------------------
echo "== in-step: the drift check on a slot that has just been seeded"
run_chk
expect_rc "in-step" "$RC" 0
expect_has "in-step" "$OUT" "match this tree"
run_chk --quiet
expect_rc "in-step --quiet" "$RC" 0
expect_eq "in-step --quiet: no output at all" "$(wc -c < "$OUT" | tr -d ' ')" "0"

# --- 4. a copy that was never seeded is STALE, by name ----------------------
echo "== never-seeded: a _conf/ copy that is absent is reported, not assumed"
rm "$FIX/_conf/superset/setup.py"
run_chk
expect_rc "never-seeded" "$RC" 1
expect_has "never-seeded" "$OUT" "STALE: _conf/superset/setup.py is MISSING"
expect_has "never-seeded" "$OUT" "bash init.sh --seed-only"
run_init --seed-only
expect_rc "never-seeded: repaired" "$RC" 0
run_chk
expect_rc "never-seeded: in step after the repair" "$RC" 0

# --- 5. THE CASE FROM THE CARD: the tree changes, _conf/ does not -----------
# This is the shape that cost a live slot its rate limiter: the file on the slot is
# new, the copy the container executes is not, and nothing said so.
echo "== differs: a changed tree file is STALE until _conf/ is re-seeded"
printf 'v2 of superset/superset_config.py — the fix\n' > "$FIX/superset/superset_config.py"
run_chk
expect_rc "differs" "$RC" 1
expect_has "differs" "$OUT" "STALE: _conf/superset/superset_config.py differs from the tree"
expect_has "differs" "$OUT" "Repair:  bash init.sh --seed-only"
expect_has "differs" "$OUT" "The stack reads _conf/"
expect_eq "differs: the stale copy is still the OLD bytes" \
  "$(cat "$FIX/_conf/superset/superset_config.py")" "v1 of superset/superset_config.py"

# --- 6. a glob-seeded file is reported by its own name ----------------------
echo "== glob: a homepage/*.yaml change is named, not swallowed by the directory"
printf 'v2 of homepage services\n' > "$FIX/homepage/config/services.yaml"
run_chk
expect_rc "glob" "$RC" 1
expect_has "glob" "$OUT" "STALE: _conf/homepage/services.yaml differs from the tree"

# --- 7. the repair: one flag, and the bytes agree again ---------------------
echo "== repair: --seed-only clears both, and leaves the untouched copies alone"
SHA_OTHER="$(sha256sum "$FIX/_conf/superset/_superset_query_context.py" | awk '{print $1}')"
run_init --seed-only
expect_rc "repair" "$RC" 0
run_chk
expect_rc "repair: in step" "$RC" 0
expect_same "repair: superset_config.py now the tree's" \
  "$FIX/superset/superset_config.py" "$FIX/_conf/superset/superset_config.py"
expect_same "repair: homepage/services.yaml now the tree's" \
  "$FIX/homepage/config/services.yaml" "$FIX/_conf/homepage/services.yaml"
expect_eq "repair: an unseeded copy was not rewritten" \
  "$(sha256sum "$FIX/_conf/superset/_superset_query_context.py" | awk '{print $1}')" "$SHA_OTHER"

# --- 7b. a rendered seed carries users, no password, 600, owned by 8978 ------
# cloudbeaver's connection file is NOT a copy of the tree's seed: init.sh renders
# this host's user names into _conf/ at seed time. Since t_e4d8ed68 (Option B) it
# renders NO password (CloudBeaver prompts on first connect) and chowns the copy
# to the dbeaver uid 8978 — the JVM runs as 8978 and cannot read a root-owned 0600
# file. The report has to ask the right questions for that file: the tree's seed
# shape, the host's user names, no plaintext password, mode 600 (and owner 8978
# when checked as root). A rotation of POSTGRES_PASSWORD no longer stales it,
# because the file never stored the password.
echo "== render: the CloudBeaver workspace file is rendered per host without a password"
SEED_REL='cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json'
CB="$FIX/_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
expect_file "render" "$CB"
expect_eq "render: the seeded copy is mode 600" "$(stat -c '%a' "$CB")" 600
cb_auth() {
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["connections"][sys.argv[2]]["configuration"]["auth-properties"].get(sys.argv[3],"<absent>"))' "$CB" "$1" "${2:-password}"
}
expect_eq "render: the EDW connection carries no password" "$(cb_auth postgres-jdbc-grocery-edw)" "<absent>"
expect_eq "render: the EDW connection carries this host's POSTGRES_USER" \
  "$(cb_auth postgres-jdbc-grocery-edw user)" "$(sed -n 's/^POSTGRES_USER=//p' "$FIX/global.env" | head -1)"
expect_eq "render: the source connection carries no password" "$(cb_auth postgres-jdbc-grocery-source)" "<absent>"
expect_eq "render: the tracked seed carries no password value" \
  "$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(sum(1 for c in d["connections"].values() if "password" in c["configuration"].get("auth-properties", {})))' "$FIX/$SEED_REL")" 0
run_chk
expect_rc "render: a freshly rendered copy is in step" "$RC" 0
# Rotating POSTGRES_PASSWORD does not stale the file: no password is stored.
sed -i 's|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=rot2|' "$FIX/global.env"
run_chk
expect_rc "render: a rotated POSTGRES_PASSWORD does not stale the passwordless copy" "$RC" 0
# A plaintext password in the workspace file IS stale — that is the Option B rule.
python3 - "$CB" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["connections"]["postgres-jdbc-grocery-edw"]["configuration"]["auth-properties"]["password"] = "leaked"
json.dump(d, open(p, "w"), indent="\t")
PY
run_chk
expect_rc "render: a plaintext password in the copy is STALE" "$RC" 1
expect_has "render: the plaintext password is named" "$OUT" "carries a plaintext password"
run_init --seed-only
run_chk
expect_rc "render: re-seeding clears the plaintext password" "$RC" 0
# A user name that disagrees with global.env is stale too.
python3 - "$CB" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["connections"]["postgres-jdbc-grocery-edw"]["configuration"]["auth-properties"]["user"] = "wronguser"
json.dump(d, open(p, "w"), indent="\t")
PY
run_chk
expect_rc "render: a wrong user name is STALE" "$RC" 1
expect_has "render: the wrong user is named" "$OUT" "holds user"
run_init --seed-only
run_chk
expect_rc "render: re-seeding clears the wrong user" "$RC" 0
# restore the section's fixture value for what follows
sed -i "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=$FIXTURE_PW|" "$FIX/global.env"
run_init --seed-only

# --- 8. --seed-only never wipes, even with --wipe, even with no TTY ---------
# A re-seed runs on a live slot whose _conf/ holds the EDW. If it could ever take
# the wipe branch it would delete the warehouse, so the guard is tested with the
# flag that WOULD delete it, non-interactively, on populated directories.
echo "== no-wipe: --seed-only --wipe deletes nothing and asks nothing"
mkdir -p "$FIX/_conf/postgres/data" "$FIX/_conf/superset/data" "$FIX/_conf/dockhand"
printf 'PGDATA-marker\n' > "$FIX/_conf/postgres/data/PG_VERSION"
printf 'cache\n'         > "$FIX/_conf/superset/data/cache.tmp"
printf 'sqlite\n'        > "$FIX/_conf/dockhand/app.db"
run_init --seed-only --wipe
expect_rc "no-wipe" "$RC" 0
expect_file "no-wipe: the EDW directory survived" "$FIX/_conf/postgres/data/PG_VERSION"
expect_file "no-wipe: superset's data dir survived" "$FIX/_conf/superset/data/cache.tmp"
expect_file "no-wipe: dockhand's db survived" "$FIX/_conf/dockhand/app.db"
expect_not "no-wipe: did not offer to delete anything" "$OUT" "Delete all existing _conf/"
expect_not "no-wipe: did not need a TTY" "$OUT" "REFUSING"

# --- 9. a plain init still seeds (the refactor did not move the seed out) ----
# seed_conf is now a function called by both paths; this is the assertion that the
# ordinary `bash init.sh` still performs the seed step and still keeps a populated
# _conf/ when there is no TTY to ask about wiping one.
echo "== full init: the ordinary run still seeds, and still refuses to wipe untold"
run_init
expect_rc "full init" "$RC" 0
expect_has "full init" "$OUT" "=== Seeding superset ==="
expect_has "full init" "$OUT" "=== Seeding cloudbeaver workspace ==="
expect_has "full init" "$OUT" "=== Seeding homepage config ==="
expect_same "full init: superset_config.py is the tree's" \
  "$FIX/superset/superset_config.py" "$FIX/_conf/superset/superset_config.py"
expect_file "full init: the populated _conf/ was kept" "$FIX/_conf/postgres/data/PG_VERSION"
# It DOES ask (and refuses): that is init.sh's documented no-TTY behaviour, and the
# surviving PG_VERSION above is the assertion that the refusal was honoured.
expect_has "full init: refused to wipe without a TTY" "$OUT" "Treating a non-interactive run as NO"

# --- 10. cannot ask is NOT in step ------------------------------------------
echo "== cannot-ask: no init.sh beside the check -> exit 2, never green"
mkdir -p "$TMP/bare/scripts"
cp "$CHK" "$TMP/bare/scripts/check-conf-drift.sh"
set +e; bash "$TMP/bare/scripts/check-conf-drift.sh" > "$OUT" 2>&1; RC=$?; set -e
expect_rc "cannot-ask" "$RC" 2
expect_has "cannot-ask" "$OUT" "cannot ask"
expect_not "cannot-ask" "$OUT" "match this tree"

echo
if [ "$FAIL" = "0" ]; then
    echo "OK: $PASS assertions passed"
    exit 0
fi
echo "FAILED: $FAIL of $((PASS + FAIL)) assertions"
exit 1
