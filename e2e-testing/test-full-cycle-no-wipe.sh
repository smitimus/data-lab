#!/usr/bin/env bash
# Offline guard for `full-cycle.sh --no-wipe` phase 3 (t_4a1a8fe2).
#
# The defect this pins: --no-wipe only cleared WIPE, so phase 3 still ran
# generate-secrets.sh, whose rotation branch rewrites POSTGRES_PASSWORD / S3_* on
# any host that still holds the published defaults. On a LIVE slot those are the
# values the running Postgres role and MinIO hold, and neither follows the file —
# phase 4 then failed its own EDW assertion (measured on dev/106), and airflow,
# superset, dbt-docs and cloudbeaver lost the EDW on the next restart.
#
# Two halves, both offline:
#
#   A. control flow — phase_reseed() is EXTRACTED from the script under test (the
#      test-full-cycle-guard.sh idiom) and run over a fixture tree whose
#      generate-secrets.sh and init.sh are stubs that record their argv. Asserts
#      --no-rotate is passed exactly when a live _conf/ exists, and that a failed
#      generate-secrets stops the phase before init.sh.
#   B. behaviour — the SHIPPED generate-secrets.sh, copied into a throwaway tree,
#      is run --no-rotate over the exact live shape (published defaults, S3 lines
#      carrying their trailing comments): the three key lines must stay
#      byte-identical (sha256) with exit 0. The no-flag control on the same bytes
#      must rotate, so --no-rotate has teeth; a genuinely absent key must still be
#      filled, so a live slot that lost one is repaired rather than left broken.
#
# Nothing in the tree is written; every fixture is under a mktemp dir.
#
# usage: bash test-full-cycle-no-wipe.sh [tree]        (default: the repo root)
set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TREE=$(cd "${1:-$HERE}" && pwd)
FULL="$TREE/e2e-testing/full-cycle.sh"
GEN="$TREE/generate-secrets.sh"
README="$TREE/e2e-testing/README.md"

FAIL=0
CHECKS=0
pass() { printf '  ok   %s\n' "$*"; CHECKS=$((CHECKS + 1)); }
fail() { printf '  FAIL %s\n' "$*"; CHECKS=$((CHECKS + 1)); FAIL=$((FAIL + 1)); }
eq()   { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1 (got '$2' want '$3')"; fi; }
has()  { if grep -qF -- "$3" <<<"$2"; then pass "$1"; else fail "$1 (no '$3')"; fi; }
hasnt(){ if grep -qF -- "$3" <<<"$2"; then fail "$1 (has '$3')"; else pass "$1"; fi; }

[ -f "$FULL" ] || { echo "FATAL: no full-cycle.sh at $FULL"; exit 2; }
[ -f "$GEN" ]  || { echo "FATAL: no generate-secrets.sh at $GEN"; exit 2; }

WORK=$(mktemp -d "${TMPDIR:-/tmp}/fc-nowipe.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

# ===========================================================================
# A. the shipped phase_reseed(), extracted and driven with stub generators
# ===========================================================================
BODY=$(sed -n '/^phase_reseed() {/,/^}/p' "$FULL")
if [ -z "$BODY" ]; then
  echo "FATAL: phase_reseed() not found in $FULL — the extraction cannot be built."
  exit 1
fi
printf '%s\n' "$BODY" > "$WORK/phase_reseed.sh"
grep -qF -- '--no-rotate' "$WORK/phase_reseed.sh" \
  && pass "extracted phase_reseed() asks generate-secrets.sh for --no-rotate" \
  || fail "extracted phase_reseed() never mentions --no-rotate"

# make_slot <name> <live|wiped|empty> [gen-rc] [old-generator]
# The default stub stands in for the NEW generate-secrets.sh, so it carries the
# flag name (the phase refuses to run a generator that does not). The
# "old-generator" variant has no argument parsing, exactly like a slot whose tree
# predates t_4a1a8fe2.
make_slot() {
  local d="$WORK/slot-$1" kind="$2" rc="${3:-0}" old="${4:-}"
  mkdir -p "$d"
  case "$kind" in
    live)  mkdir -p "$d/_conf/postgres/data"; : > "$d/_conf/postgres/data/PG_VERSION" ;;
    empty) mkdir -p "$d/_conf" ;;
    wiped) : ;;   # no _conf/ at all
  esac
  if [ -n "$old" ]; then
    cat > "$d/generate-secrets.sh" <<'EOS'
#!/usr/bin/env bash
# an older copy: no argument parsing at all — every argv is silently ignored
printf '%s\n' "argc=$#" "argv=$*" > "${STUB_OUT:?}"
exit "${STUB_RC:-0}"
EOS
  else
    cat > "$d/generate-secrets.sh" <<'EOS'
#!/usr/bin/env bash
# stands in for the shipped generator: it understands --no-rotate
printf '%s\n' "argc=$#" "argv=$*" > "${STUB_OUT:?}"
exit "${STUB_RC:-0}"
EOS
  fi
  cat > "$d/init.sh" <<'EOS'
#!/usr/bin/env bash
echo "init" >> "${STUB_INIT:?}"
exit 0
EOS
  chmod +x "$d/generate-secrets.sh" "$d/init.sh"
  printf '%s' "$d"
}

# run_phase <slot dir> <WIPE true|false>  -> the phase's own output
run_phase() {
  local slot="$1" wipe="$2"
  ( set -uo pipefail
    fail() { echo "FAIL:$*"; }
    pass() { echo "PASS:$*"; }
    DATALAB="$slot"
    WIPE="$wipe"
    . "$WORK/phase_reseed.sh"
    phase_reseed )
}

case_run() {  # case_run <label> <kind> <WIPE> <want-argv|not-called> <want-init> [gen-rc] [old-generator]
  # Called DIRECTLY (never in a command substitution): the assertions below
  # increment the file-scope counters and a subshell would throw them away. The
  # phase's output is handed back through the global OUT.
  local label="$1" kind="$2" wipe="$3" want_argv="$4" want_init="$5" rc="${6:-0}" old="${7:-}"
  local slot out argv init_called
  slot=$(make_slot "$label" "$kind" "$rc" "$old")
  rm -f "$slot/argv.txt" "$slot/init.txt"
  out=$(STUB_OUT="$slot/argv.txt" STUB_INIT="$slot/init.txt" STUB_RC="$rc" \
        run_phase "$slot" "$wipe" 2>&1)
  # a "not-called" case leaves argv.txt absent: `sed` exits 2 there, and an
  # assignment would adopt that status and abort under an inherited `set -e`
  argv=$(sed -n 's/^argv=//p' "$slot/argv.txt" 2>/dev/null || true)
  init_called=no; [ -f "$slot/init.txt" ] && init_called=yes
  if [ "$want_argv" = "not-called" ]; then
    [ -f "$slot/argv.txt" ] && fail "$label: generate-secrets.sh was called but must not be" \
                            || pass "$label: generate-secrets.sh was not called"
  else
    eq "$label: generate-secrets.sh argv" "$argv" "$want_argv"
  fi
  eq "$label: init.sh ran" "$init_called" "$want_init"
  OUT="$out"
}

echo
echo "== A. phase_reseed() control flow (stubbed generators)"
case_run live-conf-no-wipe live false "--no-rotate" yes
has  "live-conf-no-wipe: phase reports --no-rotate" "$OUT" "--no-rotate"
has  "live-conf-no-wipe: phase passes" "$OUT" "PASS:reseed"

case_run wiped-conf-no-wipe wiped false "" yes
has  "wiped-conf-no-wipe: phase says it is generating fresh secrets" "$OUT" "fresh secrets"
has  "wiped-conf-no-wipe: phase passes" "$OUT" "PASS:reseed"

case_run empty-conf-no-wipe empty false "" yes
has  "empty-conf-no-wipe: an EMPTY _conf/ is not a live slot" "$OUT" "fresh secrets"

case_run live-conf-full-wipe live true "" yes
hasnt "live-conf-full-wipe: the wipe path never asks for --no-rotate" "$OUT" "--no-rotate"
has  "live-conf-full-wipe: full path describes fresh secrets" "$OUT" "fresh secrets"

case_run live-conf-gen-fails live false "--no-rotate" no 7
has  "live-conf-gen-fails: phase reports the generator failure" "$OUT" "FAIL:generate-secrets"
hasnt "live-conf-gen-fails: phase does not claim a pass" "$OUT" "PASS:reseed"

# A slot whose tree still carries the OLD generator: it would ignore the flag and
# rotate the live credentials, so the phase must refuse instead of reporting a
# pass. This is the "the harness and the generator are different trees" hazard.
case_run live-conf-old-generator live false not-called no 0 old
has  "live-conf-old-generator: phase refuses and names the reason" "$OUT" "predates --no-rotate"
hasnt "live-conf-old-generator: phase does not claim a pass" "$OUT" "PASS:reseed"

# ===========================================================================
# B. the shipped generate-secrets.sh: --no-rotate on the live shape
# ===========================================================================

# The three key lines, exactly as written in global.env.
KEY_LINES='^(POSTGRES_PASSWORD|S3_ACCESS_KEY|S3_SECRET_KEY)='
keys_sha() { grep -E "$KEY_LINES" "$1" | sha256sum | cut -d' ' -f1; }
val()      { sed -n "s/^$2=//p" "$1" | head -1 \
               | sed -E 's/[[:space:]]+#.*$//; s/[[:space:]]+$//'; }

# make_fixture <dir> <pg> <s3a> <s3s>
# A throwaway copy of the two scripts plus global.env, with the five string
# secrets already per-host so ONLY the three keys under test can move. The
# S3 pair is written the way a live host holds it: with the trailing comment
# that made the original reader skip the rotation (t_eee5f92c).
make_fixture() {
  local d="$1" pg="$2" s3a="$3" s3s="$4"
  mkdir -p "$d"
  cp "$GEN" "$TREE/global-env-sync.py" "$TREE/global.env" "$d/"
  chmod +x "$d/generate-secrets.sh"
  sed -i \
    -e 's|^AIRFLOW_SECRET_KEY=.*|AIRFLOW_SECRET_KEY=fxShared01|' \
    -e 's|^AIRFLOW_JWT_SECRET=.*|AIRFLOW_JWT_SECRET=fxShared01|' \
    -e 's|^SUPERSET_SECRET_KEY=.*|SUPERSET_SECRET_KEY=fxShared01|' \
    -e 's|^AIRFLOW_FERNET_KEY=.*|AIRFLOW_FERNET_KEY=fxFernet01|' \
    -e 's|^ENCRYPTION_KEY=.*|ENCRYPTION_KEY=fxDockKey1|' \
    -e 's|^CB_ADMIN_PASSWORD=.*|CB_ADMIN_PASSWORD=fxCbPass01|' \
    "$d/global.env"
  sed -i "/^POSTGRES_PASSWORD=/d;/^S3_ACCESS_KEY=/d;/^S3_SECRET_KEY=/d" "$d/global.env"
  printf 'POSTGRES_PASSWORD=%s\n' "$pg" >> "$d/global.env"
  printf 'S3_ACCESS_KEY=%s   # ${S3_ACCESS_KEY} - MinIO root user (default)\n' "$s3a" >> "$d/global.env"
  printf 'S3_SECRET_KEY=%s   # ${S3_SECRET_KEY} - MinIO root password (>=8 chars; MinIO enforces min 8)\n' "$s3s" >> "$d/global.env"
  mkdir -p "$d/alpha"
  printf 'services: {}\n' > "$d/alpha/compose.yaml"
  sed -n 's/^\([A-Z0-9_]*\)=.*/\1=placeholder/p' "$d/global.env" > "$d/alpha/.env"
  printf '%s' "$d"
}

echo
echo "== B1. --no-rotate over the live shape: the three lines are byte-identical"
LIVE=$(make_fixture "$WORK/live" postgres admin adminadmin)
BEFORE=$(keys_sha "$LIVE/global.env")
OUT=$( (cd "$LIVE" && bash generate-secrets.sh --no-rotate) 2>&1 ); RC=$?
AFTER=$(keys_sha "$LIVE/global.env")
eq   "exit code" "$RC" 0
eq   "sha256 of the three key lines unchanged" "$AFTER" "$BEFORE"
eq   "POSTGRES_PASSWORD still the live value" "$(val "$LIVE/global.env" POSTGRES_PASSWORD)" postgres
eq   "S3_ACCESS_KEY still the live value" "$(val "$LIVE/global.env" S3_ACCESS_KEY)" admin
eq   "S3_SECRET_KEY still the live value" "$(val "$LIVE/global.env" S3_SECRET_KEY)" adminadmin
has  "--no-rotate names the kept EDW credential" "$OUT" "--no-rotate: POSTGRES_PASSWORD"
has  "--no-rotate names the kept MinIO pair" "$OUT" "--no-rotate: S3_ACCESS_KEY/S3_SECRET_KEY"
hasnt "no rotation is reported" "$OUT" "held a published default — rotating"
hasnt "no client-side sync of a non-existent rotation is implied" "$OUT" "Set POSTGRES_PASSWORD"
# the trailing comment survives: the line is not rewritten at all
grep -qF 'S3_ACCESS_KEY=admin   # ${S3_ACCESS_KEY} - MinIO root user (default)' "$LIVE/global.env" \
  && pass "the published S3 line keeps its trailing comment (untouched bytes)" \
  || fail "the published S3 line was rewritten"

echo
echo "== B2. idempotence: a second --no-rotate run changes nothing either"
OUT=$( (cd "$LIVE" && bash generate-secrets.sh --no-rotate) 2>&1 ); RC=$?
eq "second run exit code" "$RC" 0
eq "second run leaves the three lines identical" "$(keys_sha "$LIVE/global.env")" "$BEFORE"

echo
echo "== B3. teeth: the SAME bytes without the flag still rotate"
CTRL=$(make_fixture "$WORK/control" postgres admin adminadmin)
OUT=$( (cd "$CTRL" && bash generate-secrets.sh) 2>&1 ); RC=$?
PG2=$(val "$CTRL/global.env" POSTGRES_PASSWORD)
eq "control exit code" "$RC" 0
has "control reports the EDW rotation" "$OUT" "POSTGRES_PASSWORD held a published default — rotating it"
has "control reports the MinIO rotation" "$OUT" "S3_ACCESS_KEY/S3_SECRET_KEY held a published default"
[ "$PG2" != postgres ] && pass "control rotated POSTGRES_PASSWORD (len ${#PG2})" \
                       || fail "control did NOT rotate POSTGRES_PASSWORD — --no-rotate would be vacuous"
[ "$(val "$CTRL/global.env" S3_ACCESS_KEY)" != admin ] && pass "control rotated S3_ACCESS_KEY" \
                       || fail "control did NOT rotate S3_ACCESS_KEY"
[ "$(keys_sha "$CTRL/global.env")" != "$BEFORE" ] && pass "control's key lines differ from the live fixture" \
                       || fail "control is indistinguishable from the live fixture"

echo
echo "== B4. a genuinely ABSENT key is still filled under --no-rotate"
SENT_PG="GENERATE_ME_$(printf %s PGREQUEST)"
SENT_S3="GENERATE_ME_$(printf %s S3REQUEST)"
FRESH=$(make_fixture "$WORK/fresh" "$SENT_PG" "$SENT_S3" "$SENT_S3")
OUT=$( (cd "$FRESH" && bash generate-secrets.sh --no-rotate) 2>&1 ); RC=$?
eq "exit code" "$RC" 0
[ "$(val "$FRESH/global.env" POSTGRES_PASSWORD)" != "$SENT_PG" ] \
  && pass "--no-rotate filled an absent POSTGRES_PASSWORD" \
  || fail "--no-rotate left the sentinel in place (absent keys would go quiet)"
[ "$(val "$FRESH/global.env" S3_SECRET_KEY)" != "$SENT_S3" ] \
  && pass "--no-rotate filled an absent S3_SECRET_KEY" \
  || fail "--no-rotate left the S3 sentinel in place"
# The summary must describe the state the run produced, not the one it read:
# a filled pair is not "KEPT" (that word is for a value this run left alone).
has   "--no-rotate reports the pair it filled" "$OUT" \
      "--no-rotate filled an entirely absent object-storage root pair"
hasnt "a filled pair is not reported as KEPT" "$OUT" "still carry a published default — KEPT"

echo
echo "== B4b. a HALF-present MinIO pair is REFUSED, and nothing is written"
# Round 1 found this: needs_rotation() was per key, but the S3 branch ORed the
# pair and regenerated BOTH members, so --no-rotate replaced a published default
# when its partner was absent — and then printed "KEPT" over the rewritten line.
# The pair is ONE MinIO root credential, and half of it cannot be reconstructed
# from global.env, so the run stops before any write and names the recovery.
MIX1=$(make_fixture "$WORK/mixed1" postgres admin "$SENT_S3")
M1BEFORE=$(keys_sha "$MIX1/global.env")
if OUT=$( (cd "$MIX1" && bash generate-secrets.sh --no-rotate) 2>&1 ); then RC=0; else RC=$?; fi
eq "published+absent: exit code" "$RC" 4
eq "published+absent: three key lines byte-identical (nothing written)" \
   "$(keys_sha "$MIX1/global.env")" "$M1BEFORE"
eq "published+absent: S3_ACCESS_KEY kept the published default" \
   "$(val "$MIX1/global.env" S3_ACCESS_KEY)" admin
eq "published+absent: S3_SECRET_KEY kept the sentinel (not invented)" \
   "$(val "$MIX1/global.env" S3_SECRET_KEY)" "$SENT_S3"
eq "published+absent: POSTGRES_PASSWORD untouched too" \
   "$(val "$MIX1/global.env" POSTGRES_PASSWORD)" postgres
has "published+absent: refusal names the access-key state" "$OUT" "S3_ACCESS_KEY: published default"
has "published+absent: refusal names the secret state" "$OUT" "S3_SECRET_KEY: absent"
has "published+absent: refusal says nothing was written" "$OUT" "Nothing was written."
has "published+absent: refusal names the live-pair recovery" "$OUT" \
    "docker exec objectstore printenv RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY"
hasnt "published+absent: no rotation is claimed" "$OUT" "rotating them"

MIX2=$(make_fixture "$WORK/mixed2" postgres "$SENT_S3" adminadmin)
M2BEFORE=$(keys_sha "$MIX2/global.env")
if OUT=$( (cd "$MIX2" && bash generate-secrets.sh --no-rotate) 2>&1 ); then RC=0; else RC=$?; fi
eq "absent+published: exit code" "$RC" 4
eq "absent+published: three key lines byte-identical (nothing written)" \
   "$(keys_sha "$MIX2/global.env")" "$M2BEFORE"
eq "absent+published: S3_ACCESS_KEY kept the sentinel (not invented)" \
   "$(val "$MIX2/global.env" S3_ACCESS_KEY)" "$SENT_S3"
eq "absent+published: S3_SECRET_KEY kept the published default" \
   "$(val "$MIX2/global.env" S3_SECRET_KEY)" adminadmin
has "absent+published: refusal names the access-key state" "$OUT" "S3_ACCESS_KEY: absent"
has "absent+published: refusal names the secret state" "$OUT" "S3_SECRET_KEY: published default"

# The SAME half-present bytes WITHOUT the flag still rotate the pair together:
# the refusal belongs to --no-rotate, not to the pair — a half-rotated MinIO
# root credential is not a usable login, so the rotating path replaces both.
CTRLM=$(make_fixture "$WORK/mixed-control" postgres admin "$SENT_S3")
OUT=$( (cd "$CTRLM" && bash generate-secrets.sh) 2>&1 ); RC=$?
eq "half-present control: exit code" "$RC" 0
[ "$(val "$CTRLM/global.env" S3_ACCESS_KEY)" != admin ] \
  && pass "half-present control rotated the published S3_ACCESS_KEY" \
  || fail "half-present control kept the published S3_ACCESS_KEY"
[ "$(val "$CTRLM/global.env" S3_SECRET_KEY)" != "$SENT_S3" ] \
  && pass "half-present control filled the absent S3_SECRET_KEY" \
  || fail "half-present control left the S3 sentinel in place"

echo
echo "== B5. argument handling: an unknown flag stops the run, --help explains it"
if (cd "$LIVE" && bash generate-secrets.sh --no-rotat >/dev/null 2>&1); then RC=0; else RC=$?; fi
eq "unknown argument exits 2" "$RC" 2
OUT=$( (cd "$LIVE" && bash generate-secrets.sh --help) 2>&1 ); RC=$?
eq "--help exits 0" "$RC" 0
has "--help documents --no-rotate" "$OUT" "--no-rotate"

echo
echo "== B6. the mode is documented where the mode is chosen"
has "full-cycle.sh header explains --no-rotate" "$(sed -n '1,80p' "$FULL")" "--no-rotate"
has "e2e README explains --no-rotate" "$(cat "$README")" "--no-rotate"
has "e2e README no longer claims start+pipeline+verify only" "$(cat "$README")" \
    "KEEP the live _conf/ and its credentials"

echo
if [ "$FAIL" -eq 0 ]; then
  echo "NO-WIPE TESTS: PASS ($CHECKS assertions)"
  exit 0
else
  echo "NO-WIPE TESTS: FAIL ($FAIL of $CHECKS assertions)"
  exit 1
fi
