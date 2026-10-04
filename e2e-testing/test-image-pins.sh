#!/usr/bin/env bash
# test-image-pins.sh — the NEGATIVE tests for verify-image-pins.sh (t_c7a88c03)
#
# A pin checker that only ever reports PASS is not a checker. Every case below
# deliberately breaks something and asserts the checker FAILS, because the finding
# this card closes (H6) is precisely that a plausible-looking pin was never checked:
# during development, re-pointing dockhand to a different but perfectly valid digest
# left the checker reporting PASS. That regression is now a test case, so it cannot
# come back quietly.
#
# usage: bash test-image-pins.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SRC="${1:-$(cd "$HERE/.." && pwd)}"

PASS=0; FAIL=0
GREEN=$'\033[32m'; RED=$'\033[31m'; OFF=$'\033[0m'
[ -t 1 ] || { GREEN=""; RED=""; OFF=""; }

# A fresh throwaway copy per case: the cases mutate compose files, and a shared
# fixture would let one case's edit explain the next case's result.
fresh() { # -> path to a clean copy
  local d; d="$(mktemp -d)"
  cp -r "$SRC/." "$d"/
  echo "$d"
}

# run <dir> [args...] -> exit code, with output captured
run() { local d="$1"; shift; bash "$d/e2e-testing/verify-image-pins.sh" --repo "$d" "$@" >/tmp/pinout.$$ 2>&1; echo $?; }

expect() { # expect <name> <want: pass|fail> <got-exit>
  local name="$1" want="$2" got="$3" ok=1
  if [ "$want" = pass ]   && [ "$got" = 0 ]; then ok=0; fi
  if [ "$want" = fail ]   && [ "$got" != 0 ]; then ok=0; fi
  if [ "$ok" = 0 ]; then
    PASS=$((PASS+1)); printf '  %sok%s   %s (exit %s)\n' "$GREEN" "$OFF" "$name" "$got"
  else
    FAIL=$((FAIL+1)); printf '  %sBAD%s  %s — wanted %s, got exit %s\n' "$RED" "$OFF" "$name" "$want" "$got"
    sed 's/^/        /' /tmp/pinout.$$ | tail -12
  fi
}

echo "=== verify-image-pins.sh negative tests"
echo "fixture: $SRC"
echo

# --- 1. the happy path passes -------------------------------------------------
d="$(fresh)"; expect "unmodified tree passes" pass "$(run "$d")"; rm -rf "$d"

# --- 2. a floating tag is a failure -------------------------------------------
# This is H6 itself: re-introduce `:latest` on dockhand.
d="$(fresh)"
sed -i 's|^    image: fnsys/dockhand@sha256:.*|    image: fnsys/dockhand:latest|' "$d/dockhand/compose.yaml"
expect "dockhand back on :latest FAILS" fail "$(run "$d")"
grep -q "FLOATING TAG" /tmp/pinout.$$ && echo "         (reported as a floating tag)" || echo "         MISSING the floating-tag diagnosis"
rm -rf "$d"

# --- 3. THE REGRESSION: a re-pointed digest to another VALID digest -----------
# The case that proved the checker was worthless on its own. aeb119a8… is a real
# digest in Docker Hub (fnsys/dockhand v1.0.50), so nothing about the image is
# invalid — only that it is not the one we reviewed. This is the "green CI, stale
# artifact" trap: a plausible pin that nobody compared to anything.
d="$(fresh)"
sed -i 's|@sha256:63ffc7dd086f5d10506ccf488bcb30ce40401975212fcc1bed9ec891243c9fb4|@sha256:aeb119a8ad1082e112396b9fad60e83419318dfe6bd84ecccf99f6339a169cfc|' "$d/dockhand/compose.yaml"
expect "re-pointed VALID digest FAILS (reviewed-record check)" fail "$(run "$d")"
grep -q "does NOT match the reviewed record" /tmp/pinout.$$ \
  && echo "         (named the reviewed-record mismatch — the right diagnosis)" \
  || echo "         MISSING the reviewed-record diagnosis"
rm -rf "$d"

# --- 4. the lock going missing is a failure ----------------------------------
d="$(fresh)"; rm -f "$d/docs/image-pins.lock"
expect "missing image-pins.lock FAILS" fail "$(run "$d")"
grep -q "no record of which digests were reviewed" /tmp/pinout.$$ \
  && echo "         (explained that an unrecorded pin is unverifiable)" || echo "         MISSING that explanation"
rm -rf "$d"

# --- 5. a stale lock entry is a failure --------------------------------------
# Someone removes a stack from the tree and leaves the reviewed record claiming it.
d="$(fresh)"; rm -f "$d/homepage/compose.yaml"
expect "stale lock entry (image removed) FAILS" fail "$(run "$d")"
rm -rf "$d"

# --- 6. a new image added without a lock entry fails -------------------------
d="$(fresh)"
sed -i 's|^    image: redis:7.2-bookworm|    image: redis@sha256:0000000000000000000000000000000000000000000000000000000000000000|' "$d/airflow/compose.yaml"
expect "new pinned image with no lock entry FAILS" fail "$(run "$d")"
rm -rf "$d"

# --- 7. a digest pin without pull_policy: missing fails ----------------------
d="$(fresh)"; sed -i '/^    pull_policy: missing$/d' "$d/homepage/compose.yaml"
expect "digest pin without pull_policy: missing FAILS" fail "$(run "$d")"
rm -rf "$d"

# --- 8. a malformed digest fails ---------------------------------------------
d="$(fresh)"
sed -i 's|@sha256:643bd0be730d40f69d58028a55d1a896739333e8815786df42bc97f109ecbe61|@sha256:deadbeef|' "$d/homepage/compose.yaml"
expect "malformed (short) digest FAILS" fail "$(run "$d")"
rm -rf "$d"

# --- 9. a version tag is a warning, and --require-digest promotes it ---------
d="$(fresh)"
code="$(run "$d")"
if [ "$code" = 0 ] && grep -q "VERSION tag" /tmp/pinout.$$; then
  PASS=$((PASS+1)); printf '  %sok%s   version tags warn but do not fail by default (exit %s)\n' "$GREEN" "$OFF" "$code"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  version tags should warn and still pass (exit %s)\n' "$RED" "$OFF" "$code"
fi
expect "…and --require-digest promotes them to failures" fail "$(run "$d" --require-digest)"
rm -rf "$d"

# --- 9b. a STALE lock key whose ref carries `${…}` still fails ----------------
# The regression for the check-D reverse direction. It compared lock keys with an
# awk REGEXP built from the repo path, so any ref containing a metacharacter never
# matched: minio/verisim pins now start `${MINIO_REGISTRY:-registry.invalid}/…`,
# and `${`, `}` and `-` are all pattern syntax. The result was the check calling a
# fully consistent tree divergent (3 spurious "no compose file pins it" failures on
# a green tree).
#
# This case pins the direction that actually matters: now that the comparison is a
# fixed-string `index()`, an interpolated key that IS stale must still be caught. A
# naive "make the regexp tolerate `${}`" fix would have passed the green tree and
# silently stopped detecting stale records for exactly these refs.
d="$(fresh)"
# Drop the minio stack's compose file but leave BOTH interpolated lock keys behind.
rm -f "$d/minio/compose.yaml"
expect "stale INTERPOLATED lock key (minio removed) FAILS" fail "$(run "$d")"
grep -q "no compose file pins it" /tmp/pinout.$$ \
  && echo "         (named the stale interpolated record — the fix did not blind the check)" \
  || echo "         MISSING the stale-record diagnosis"
rm -rf "$d"

# --- 9c. and the same tree with those keys removed passes ---------------------
# The other half of the pair: the interpolated keys must not trip the check while
# the tree is consistent, or the fix above would be "detecting" nothing at all.
d="$(fresh)"
grep -hE '^[[:space:]]*image:' "$SRC"/minio/compose.yaml \
  | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]+#.*$//; s/[[:space:]]+$//' \
  | grep -E '@sha256:' | sed -E 's#/@sha256:.*#@#' > /tmp/interp-keys.$$
if [ -s /tmp/interp-keys.$$ ]; then
  grep -v -F -f /tmp/interp-keys.$$ "$d/docs/image-pins.lock" > "$d/docs/image-pins.lock.new" \
    && mv "$d/docs/image-pins.lock.new" "$d/docs/image-pins.lock"
  rm -f "$d/minio/compose.yaml"
  expect "consistent tree with interpolated keys removed PASSES" pass "$(run "$d")"
  rm -f /tmp/interp-keys.$$
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  could not derive the interpolated minio keys from compose\n' "$RED" "$OFF"
fi
rm -rf "$d"

# --- 10. a stack with no image: line at all must not pass silently ----------
# Both images of a stack must be removed, and the LOCK edit has to follow the same
# shape. `sed '/minio/d'` was the whole edit when this case was written, and it
# stopped being enough the moment minio pinned a SECOND image (admin/mc, added by
# t_03f13a8f): `/minio/d` matches only the minio line, so the admin/mc lock entry
# survived while its compose file did not — and check D's reverse direction
# correctly reported the record as stale, failing this case on a green tree.
# The checker was right and the fixture was wrong. Grep the LOCK for the images of
# the stacks being removed, by digest key, so adding a third pinned image to any
# stack cannot silently break this case again.
d="$(fresh)"; rm -f "$d/dockhand/compose.yaml" "$d/minio/compose.yaml"
# Drop every lock line naming an image of a removed stack: the compose files that
# were just deleted list exactly those refs. Fixed-string matching (`grep -F`), so
# nothing in a registry path or a digest is ever read as a pattern — the regex
# address forms (`\# re@#d`, `\|re@d`) either drop every line or abort on the `@`.
grep -hE '^[[:space:]]*image:' "$SRC"/dockhand/compose.yaml "$SRC"/minio/compose.yaml \
  | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]+#.*$//; s/[[:space:]]+$//' \
  | grep -E '@sha256:' | sed -E 's#/@sha256:.*#@#' > /tmp/removed-keys.$$
if [ ! -s /tmp/removed-keys.$$ ]; then
  FAIL=$((FAIL+1)); printf '  %sBAD%s  could not derive the removed images from the compose files\n' "$RED" "$OFF"
else
  grep -v -F -f /tmp/removed-keys.$$ "$d/docs/image-pins.lock" > "$d/docs/image-pins.lock.new" \
    && mv "$d/docs/image-pins.lock.new" "$d/docs/image-pins.lock"
  rm -f /tmp/removed-keys.$$
fi
code="$(run "$d")"
if [ "$code" = 0 ] && [ "$(grep -c 'image: lines found' /tmp/pinout.$$)" = 1 ] \
   && [ "$(grep -oE 'image: lines found: [0-9]+' /tmp/pinout.$$ | grep -oE '[0-9]+')" -gt 0 ]; then
  PASS=$((PASS+1)); printf '  %sok%s   removing stacks still leaves a real assertion count (found %s)\n' \
    "$GREEN" "$OFF" "$(grep -oE 'found: [0-9]+' /tmp/pinout.$$)"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  removing stacks broke the collection (exit %s)\n' "$RED" "$OFF" "$code"
fi
rm -rf "$d"

rm -f /tmp/pinout.$$
echo
if [ "$FAIL" = 0 ]; then
  printf 'PIN NEGATIVE TESTS: PASS (%d cases)\n' "$PASS"
  exit 0
else
  printf 'PIN NEGATIVE TESTS: FAIL (%d of %d cases failed)\n' "$FAIL" "$((PASS+FAIL))"
  exit 1
fi
