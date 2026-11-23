#!/usr/bin/env bash
# Prove the EDW/MinIO credential rotation path offline (t_eee5f92c, t_521f96b2).
#
# generate-secrets.sh now rotates POSTGRES_PASSWORD / S3_ACCESS_KEY / S3_SECRET_KEY
# on a host that still holds the published defaults. The traps this pins down:
#
#   1. the published S3 lines carry a trailing comment on live hosts
#      (`S3_ACCESS_KEY=admin   # …`), and a reader that does not strip it reads a
#      "credential" that is not the shipped default, so the rotation skips and
#      the published key survives. Part 1 asserts the rotation happens from
#      exactly that shape.
#   2. writing global.env is not the rotation; the values must also reach every
#      service .env through global-env-sync.py, or the stacks keep the old ones.
#   3. it must be idempotent on a real host: a second run skips all three, and a
#      host that already holds a per-host value is never re-rotated (part 3 —
#      the negative control that keeps part 1 from being vacuously true).
#   4. MinIO refuses to start below an 8-char root secret, so the generated value
#      must clear that floor (part 1).
#
# Runs entirely in a temp dir: nothing in the tree is written.
#
#   bash e2e-testing/test-secret-rotation-edw-minio.sh [tree]   (default: repo root)
set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TREE=${1:-$HERE}
TREE=$(cd "$TREE" && pwd)
FAIL=0
pass() { printf '  ok   %s\n' "$*"; }
fail() { printf '  FAIL %s\n' "$*"; FAIL=$((FAIL+1)); }
eq()   { [ "$2" = "$3" ] && pass "$1" || fail "$1 (got '$2' want '$3')"; }

WORK=$(mktemp -d "${TMPDIR:-/tmp}/gs-rotation.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

# ---------- fixture ---------------------------------------------------------
# $1 dir, $2 postgres value, $3 S3 access key, $4 S3 secret key
make_fixture() {
  local d="$1" pg="$2" s3a="$3" s3s="$4"
  mkdir -p "$d"
  cp "$TREE/generate-secrets.sh" "$TREE/global-env-sync.py" "$d/"
  chmod +x "$d/generate-secrets.sh"
  # The five app secrets are already per-host so only the three keys under test
  # can rotate. The three lines are then written the way test/107 holds them:
  # published defaults, S3_* carrying a trailing comment.
  cp "$TREE/global.env" "$d/global.env"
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
  local svc
  for svc in alpha beta; do
    mkdir -p "$d/$svc"
    printf 'services: {}\n' > "$d/$svc/compose.yaml"
    {
      echo "# Global variables (synced from stacks/global.env)"
      sed -n 's/^\([A-Z0-9_]*\)=.*/\1=placeholder/p' "$d/global.env"
    } > "$d/$svc/.env"
  done
}

val() { sed -n "s/^$2=//p" "$1" | head -1 | sed -E 's/[[:space:]]+#.*$//; s/[[:space:]]+$//'; }

echo "== part 1: rotation of the three published defaults (with the live comment shape)"
F1="$WORK/one"; make_fixture "$F1" postgres admin adminadmin
OUT1=$(cd "$F1" && bash generate-secrets.sh 2>&1)
printf '%s\n' "$OUT1" | grep -q 'POSTGRES_PASSWORD held a published default' && pass "POSTGRES_PASSWORD recognised as a published default" || fail "POSTGRES_PASSWORD not recognised as a published default"
printf '%s\n' "$OUT1" | grep -q 'S3_ACCESS_KEY/S3_SECRET_KEY held a published default' && pass "S3 pair recognised through its trailing comment" || fail "S3 pair NOT rotated (trailing-comment trap)"
PG1=$(val "$F1/global.env" POSTGRES_PASSWORD); S3A1=$(val "$F1/global.env" S3_ACCESS_KEY); S3S1=$(val "$F1/global.env" S3_SECRET_KEY)
[ "$PG1" != postgres ] && pass "POSTGRES_PASSWORD replaced" || fail "POSTGRES_PASSWORD still the published default"
[ "${#PG1}" -ge 16 ] && pass "POSTGRES_PASSWORD length ${#PG1} >= 16" || fail "POSTGRES_PASSWORD too short (${#PG1})"
[ "$S3A1" != admin ] && pass "S3_ACCESS_KEY replaced" || fail "S3_ACCESS_KEY still 'admin'"
[ "$S3S1" != adminadmin ] && pass "S3_SECRET_KEY replaced" || fail "S3_SECRET_KEY still 'adminadmin'"
[ "${#S3S1}" -ge 8 ] && pass "S3_SECRET_KEY length ${#S3S1} clears MinIO's 8-char floor" || fail "S3_SECRET_KEY below MinIO's floor (${#S3S1})"
case "$PG1$S3A1$S3S1" in *[!A-Za-z0-9_-]*) fail "a generated value carries a shell/URL metacharacter";; *) pass "all generated values are [A-Za-z0-9_-]" ;; esac
[ "$(stat -c %a "$F1/global.env")" = 600 ] && pass "global.env left 0600" || fail "global.env mode $(stat -c %a "$F1/global.env")"
for svc in alpha beta; do
  eq "$svc/.env POSTGRES_PASSWORD follows global" "$(val "$F1/$svc/.env" POSTGRES_PASSWORD)" "$PG1"
  eq "$svc/.env S3_ACCESS_KEY follows global" "$(val "$F1/$svc/.env" S3_ACCESS_KEY)" "$S3A1"
  eq "$svc/.env S3_SECRET_KEY follows global" "$(val "$F1/$svc/.env" S3_SECRET_KEY)" "$S3S1"
done

echo "== part 2: idempotence — a second run skips all three on a real host"
OUT2=$(cd "$F1" && bash generate-secrets.sh 2>&1)
for k in POSTGRES_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY; do
  printf '%s\n' "$OUT2" | grep -q "$k already set — skip" && pass "$k: second run reports 'already set — skip'" || fail "$k: second run did not report skip"
done
eq "second run changed nothing (POSTGRES_PASSWORD)" "$(val "$F1/global.env" POSTGRES_PASSWORD)" "$PG1"
eq "second run changed nothing (S3_ACCESS_KEY)" "$(val "$F1/global.env" S3_ACCESS_KEY)" "$S3A1"
eq "second run changed nothing (S3_SECRET_KEY)" "$(val "$F1/global.env" S3_SECRET_KEY)" "$S3S1"

echo "== part 3: negative control — a per-host value is NOT re-rotated"
F2="$WORK/two"; make_fixture "$F2" "alreadyPerHostValue0123456789abcd" alreadyhostkey alreadyhostsecret
OUT3=$(cd "$F2" && bash generate-secrets.sh 2>&1)
eq "PG per-host value untouched" "$(val "$F2/global.env" POSTGRES_PASSWORD)" "alreadyPerHostValue0123456789abcd"
eq "S3 access per-host value untouched" "$(val "$F2/global.env" S3_ACCESS_KEY)" "alreadyhostkey"
eq "S3 secret per-host value untouched" "$(val "$F2/global.env" S3_SECRET_KEY)" "alreadyhostsecret"
printf '%s\n' "$OUT3" | grep -q 'S3_ACCESS_KEY already set — skip' && pass "negative control reported a skip" || fail "negative control did not report a skip"

echo "== part 4: sentinel values (a tree that ships sentinels, not defaults)"
F3="$WORK/three"
SENT_PG="GENERATE_ME_$(printf %s PGREQUEST)"
SENT_S3="GENERATE_ME_$(printf %s S3REQUEST)"
make_fixture "$F3" "$SENT_PG" "$SENT_S3" "$SENT_S3"
(cd "$F3" && bash generate-secrets.sh >/dev/null 2>&1)
[ "$(val "$F3/global.env" POSTGRES_PASSWORD)" != "$SENT_PG" ] && pass "sentinel POSTGRES_PASSWORD replaced" || fail "sentinel POSTGRES_PASSWORD survived"
[ "$(val "$F3/global.env" S3_SECRET_KEY)" != "$SENT_S3" ] && pass "sentinel S3_SECRET_KEY replaced" || fail "sentinel S3_SECRET_KEY survived"

echo
if [ "$FAIL" -eq 0 ]; then echo "SECRET-ROTATION TESTS: PASS"; else echo "SECRET-ROTATION TESTS: $FAIL FAILED"; fi
exit $(( FAIL > 0 ))
