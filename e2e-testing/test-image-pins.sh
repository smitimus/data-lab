#!/usr/bin/env bash
# test-image-pins.sh — the NEGATIVE tests for verify-image-pins.sh (t_c7a88c03)
#                      plus the doc-table↔lock check that no checker owns (t_c5efef3b)
#
# A pin checker that only ever reports PASS is not a checker. Every case below
# deliberately breaks something and asserts a gate FAILS — the checker, or for cases
# 15-17 the doc-table comparison — because the finding
# this card closes (H6) is precisely that a plausible-looking pin was never checked:
# during development, re-pointing dockhand to a different but perfectly valid digest
# left the checker reporting PASS. That regression is now a test case, so it cannot
# come back quietly.
#
# usage: bash test-image-pins.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SRC="${1:-$(cd "$HERE/.." && pwd)}"

# The verisim fallback digest as the TREE currently declares it. Cases 9d/9e/9f
# plant a re-point by replacing this value; hardcoding it here meant every re-pin
# turned those plants into no-ops that still "passed" (the 1.3.5 release-gate
# lesson: a mutation that proves nothing must not be able to report success).
# Derived, and every plant is checked with plant() below, so drift fails loudly.
VDIGEST="$(grep -oE 'VERISIM_IMAGE_DIGEST:-sha256:[0-9a-f]{64}' \
  "$SRC/verisim-grocery/compose.yaml" | sed 's/.*:-//')"

# The slot-local pin the tree carries (docs/image-pins.lock marker `[slot-local …]`).
# Derived, not hardcoded: a re-pin of that line must not turn the cases below into
# no-ops that still "pass". Empty values fail loudly at the first case that uses them.
SLOT_LINE="$(grep -n '^[^#].*\[slot-local host=' "$SRC/docs/image-pins.lock" | head -1)"
SLOT_LINE_NO="${SLOT_LINE%%:*}"
SLOT_LINE="${SLOT_LINE#*:}"
SLOT_KEY="$(printf '%s' "$SLOT_LINE" | sed -E 's/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
SLOT_REPO="${SLOT_KEY%@sha256:*}"
SLOT_HEX="$(printf '%s' "$SLOT_KEY" | sed 's/.*@sha256://' | cut -c1-12)"
SLOT_CTR="$(printf '%s' "$SLOT_LINE" | sed -nE 's/.*container=([A-Za-z0-9_.-]+).*/\1/p')"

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

# plant <file> <sed-expression> — apply an edit to a fixture and FAIL LOUDLY if it
# changed nothing. Every case below asserts that a broken tree makes the checker
# red; if the "break" silently misses, the checker is being asked a question the
# case did not ask, and the case proves the opposite of what it claims. This is the
# bug that let verisim cut 1.3.5: a plant that matched nothing and a gate asserted
# to fail on it.
plant() { # plant <file> <sed-expression>
  local f="$1" expr="$2" before after
  before="$(cksum < "$f")"
  sed -i "$expr" "$f"
  after="$(cksum < "$f")"
  if [ "$before" = "$after" ]; then
    FAIL=$((FAIL+1))
    printf '  %sBAD%s  plant changed nothing in %s — the fixture has drifted from the tree (VDIGEST=%s)\n' \
      "$RED" "$OFF" "${f#"$d"/}" "${VDIGEST:-<underived>}"
  fi
}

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
sed -i 's|@sha256:ec63e06a52b4050c239f21a7d2206d4eb126a51193d71b5d68a8d69cbf83371f|@sha256:aeb119a8ad1082e112396b9fad60e83419318dfe6bd84ecccf99f6339a169cfc|' "$d/dockhand/compose.yaml"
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
# Derive the digest rather than naming it: a hardcoded value turned this plant into
# a no-op at the v2.9.1 re-pin (t_223fc97b) and the case reported a FALSE PASS on a
# fixture it had never broken — the same trap the VDIGEST comment above records.
plant "$d/homepage/compose.yaml" 's|\(ghcr.io/gethomepage/homepage@sha256:\)[0-9a-f]\{64\}|\1deadbeef|'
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
# matched: a pin written with a `${VAR:-default}` group carries `${`, `}` and `-`,
# all pattern syntax. The result was the check calling a fully consistent tree
# divergent (3 spurious "no compose file pins it" failures on a green tree).
#
# This case pins the direction that actually matters: now that the comparison is a
# fixed-string `index()`, an interpolation-bearing key that IS stale must still be
# caught. A naive "make the regexp tolerate `${}`" fix would have passed the green
# tree and silently stopped detecting stale records for exactly these refs.
#
# REBASED 261219 (t_18b938c5): the live lock key is now the literal
# `docker.io/smiti/verisim-grocery@sha256:…` — the registry-prefix indirection was
# retired, so no live lock entry carries `${…}`. The case therefore plants a
# synthetic registry-prefix interpolation (the old `${…:-…}/…` shape, kept as a
# fixture only) onto the grocery key before dropping the compose file: the stale
# key is interpolated again and must still fail.
d="$(fresh)"
plant "$d/docs/image-pins.lock" \
  "s|^docker.io/smiti/verisim-grocery@$VDIGEST|\${TEST_REGISTRY:-docker.io/smiti}/verisim-grocery@$VDIGEST|"
rm -f "$d/verisim-grocery/compose.yaml"
expect "stale INTERPOLATED lock key (verisim-grocery removed) FAILS" fail "$(run "$d")"
grep -q "no compose file pins it" /tmp/pinout.$$ \
  && echo "         (named the stale interpolated record — the fix did not blind the check)" \
  || echo "         MISSING the stale-record diagnosis"
rm -rf "$d"

# --- 9c. and the same tree with that key removed passes ----------------------
# The other half of the pair: the grocery key must not trip the check while the
# tree is consistent, or the fix above would be "detecting" nothing at all.
d="$(fresh)"
# Only real lock entries, not the prose above them: comment lines mention
# `verisim-grocery@sha256:…` too, and a key derived from one of those would strip
# to an empty pattern — which `grep -f` reads as "match everything".
grep -E '^[^#]*verisim-grocery@sha256:' "$d/docs/image-pins.lock" \
  | sed -E 's/[[:space:]]*#.*$//; s/[[:space:]]+$//' > /tmp/interp-keys.$$
if [ -s /tmp/interp-keys.$$ ]; then
  grep -v -F -f /tmp/interp-keys.$$ "$d/docs/image-pins.lock" > "$d/docs/image-pins.lock.new" \
    && mv "$d/docs/image-pins.lock.new" "$d/docs/image-pins.lock"
  rm -f "$d/verisim-grocery/compose.yaml"
  expect "consistent tree with the grocery key removed PASSES" pass "$(run "$d")"
  rm -f /tmp/interp-keys.$$
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  could not derive the verisim-grocery lock key\n' "$RED" "$OFF"
fi
rm -rf "$d"

# --- 9d. THE REGRESSION t_3ad51939 exists for: a digest re-point INSIDE ${…:-…} --
# Since 261025 the verisim digest lives behind `${VERISIM_IMAGE_DIGEST:-sha256:…}`,
# so the compose text and the lock text stopped being the same string. The checker
# compared exact strings, which meant this edit produced no comparison at all: the
# line was classified "pinned to a VERSION tag" (it contained no literal `@sha256:`)
# and skipped checks B, C, D-forward and E. Re-pointing the most safety-critical pin
# in the repo therefore PASSED the gate — H6's thesis, on the one image whose loss
# has already cost data dirs. The digest below is deliberately a well-formed
# different one: nothing about it is invalid, only not the digest we reviewed.
REPIN=sha256:c8d0439793b0d9a1f6a1e0e0d6a1c5c8e0a8c0f4b0a2d3e4f5a6b7c8d9e0f1a2
d="$(fresh)"
plant "$d/verisim-grocery/compose.yaml" \
  "s|VERISIM_IMAGE_DIGEST:-$VDIGEST|VERISIM_IMAGE_DIGEST:-$REPIN|"
expect "verisim digest re-pointed INSIDE the interpolation FAILS" fail "$(run "$d")"
grep -q "does NOT match the reviewed record" /tmp/pinout.$$ \
  && echo "         (the interpolated ref was compared — the gate sees this pin again)" \
  || echo "         MISSING the reviewed-record diagnosis"
rm -rf "$d"

# --- 9e. the lock re-pointed to a different VALID digest ----------------------
# The card's stated negative control, and the half 9d does not cover: a reviewed
# record edited on its own. Before 261116 this was the ONLY shape that could fail,
# and it could not fail for an interpolated pin at all.
d="$(fresh)"
plant "$d/docs/image-pins.lock" "s|verisim-grocery@$VDIGEST|verisim-grocery@$REPIN|"
expect "lock digest re-pointed to another valid digest FAILS" fail "$(run "$d")"
grep -q "does NOT match the reviewed record" /tmp/pinout.$$ \
  && echo "         (named the reviewed-record mismatch)" \
  || echo "         MISSING the reviewed-record diagnosis"
rm -rf "$d"

# --- 9f. an interpolation with NO default is a failure, not a warning ----------
# The hardening that stops the NEXT env indirection from silently re-blinding the
# gate. `${VAR}` cannot be reduced, so the pin's address depends on a slot's
# environment and nothing can compare it to the record. Before this, such a ref fell
# through to the version-tag warning and the digest went unchecked — the exact shape
# of the 261025 defect, one `:-` away.
d="$(fresh)"
plant "$d/verisim-grocery/compose.yaml" \
  "s|^    image: .*|    image: docker.io/smiti/verisim-grocery@\${VERISIM_IMAGE_DIGEST}|"
expect "interpolation with no default FAILS as not-checkable (digest group)" fail "$(run "$d")"
grep -q "not checkable" /tmp/pinout.$$ \
  && echo "         (said the pin cannot be compared, not that it is a version tag)" \
  || echo "         MISSING the not-checkable diagnosis"
rm -rf "$d"

# --- 9g. an interpolated lock key reducing to the literal is equally valid ----
# The lock ships the resolved literal registry prefix; the compose ref is literal
# there too (the prefix indirection retired 261219, t_18b938c5). A lock key that
# spells the SAME default through a `${VAR:-default}` prefix group must reduce to
# the same string and pass — otherwise the checker would be "compare exact strings
# again, but only sometimes". The synthetic variable is a fixture only.
d="$(fresh)"
plant "$d/docs/image-pins.lock" \
  "s|^docker.io/smiti/verisim-grocery@$VDIGEST|\${TEST_REGISTRY:-docker.io/smiti}/verisim-grocery@$VDIGEST|"
expect "lock key written with an interpolated prefix still PASSES" pass "$(run "$d")"
rm -rf "$d"

# --- 10. a stack with no image: line at all must not pass silently ----------
# Every image of a stack must be removed, and the LOCK edit has to follow the same
# shape. `sed '/minio/d'` was the whole edit when this case was written, and it
# stopped being enough the moment minio pinned a SECOND image (admin/mc, added by
# t_03f13a8f): `/minio/d` matches only the minio line, so the dead lock entry
# survived while its compose file did not — and check D's reverse direction
# correctly reported the record as stale, failing this case on a green tree.
# The checker was right and the fixture was wrong. Grep the LOCK for the images of
# the stacks being removed, by digest key, so adding a second pinned image to any
# stack cannot silently break this case again — which is exactly what the swap did
# to objectstore (rustfs + amazon/aws-cli, 261209).
d="$(fresh)"; rm -f "$d/dockhand/compose.yaml" "$d/objectstore/compose.yaml"
# Drop every lock line naming an image of a removed stack: the compose files that
# were just deleted list exactly those refs. Fixed-string matching (`grep -F`), so
# nothing in a registry path or a digest is ever read as a pattern — the regex
# address forms (`\# re@#d`, `\|re@d`) either drop every line or abort on the `@`.
grep -hE '^[[:space:]]*image:' "$SRC"/dockhand/compose.yaml "$SRC"/objectstore/compose.yaml \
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
  # The count, not the whole `found: N` phrase: this message used to read
  # "(found found: 11)" because the printf added "found" to a grep that already
  # carried it. The gate's own output has to be readable to be trusted.
  PASS=$((PASS+1)); printf '  %sok%s   removing stacks still leaves a real assertion count (found %s)\n' \
    "$GREEN" "$OFF" "$(grep -oE 'image: lines found: [0-9]+' /tmp/pinout.$$ | grep -oE '[0-9]+')"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  removing stacks broke the collection (exit %s)\n' "$RED" "$OFF" "$code"
fi
rm -rf "$d"

# --- 11-14. --online: a sentinel host is NOT PROBED, a supplied host IS --------
# t_606fd550. Until 261116 `--online` could not pass on ANY correct tree: the
# minio stack's registry was `${MINIO_REGISTRY:-registry.invalid}` and the
# committed default is a reserved, by-design unresolvable name, so check E handed
# it to the registry probe and failed on the transport error — a standing false
# failure in the mode docs/image-pins.md prescribes for proving a pin on a slot.
#
# These cases need NO network. The probe is replaced by a stub that records exactly
# what check E asked for and answers on request, which is what makes the assertions
# possible at all: the point of the fix is *which host and which digest* gets probed,
# and that is only observable by watching the call.
#
# REBASED 261209 (t_2c9dfdd8): the minio stack WAS the only sentinel ref in the
# tree, and it is gone — every live pin is public now. Deleting these cases would
# drop the coverage of check E's sentinel handling, which is still code the gate
# runs and docs/image-pins.md still documents; leaving them pointed at minio would
# have made them assert against a file that no longer exists (13 and 14 would have
# gone red on a green tree). So each case PLANTS one synthetic sentinel stack into
# a throwaway copy: the mechanism is exercised against a real fixture, and the live
# tree carries no sentinel at all.
mkstub() { # <dir> -> writes a network-free registry-digest.sh into the copy
  cat > "$1/e2e-testing/lib/registry-digest.sh" <<'STUB'
#!/usr/bin/env bash
# test stub for check E: no network, answers from $STUB_FAIL
printf '%s %s\n' "$1" "$2" >> "${STUB_LOG:?STUB_LOG unset}"
case "${STUB_FAIL:-}" in
  *"$1@$2"*) echo "UNREACHABLE 404-not-found $1 (image deleted upstream)"; exit 1 ;;
esac
echo "OK $1@$2"; exit 0
STUB
}

# The fixture pin. A synthetic 64-hex digest, and an owner the live tree never
# names, so a failure here can only be about the sentinel logic.
SENT_DIG="sha256:$(printf 'c%.0s' $(seq 1 64))"
SENT_KEY='${TEST_SENTINEL_REGISTRY:-registry.invalid}/test/sentinel@'"$SENT_DIG"
plant_sentinel() { # <dir> -> adds a stack whose registry host IS the sentinel
  mkdir -p "$1/sentinelprobe"
  {
    echo 'services:'
    echo '  sentinelprobe:'
    echo '    image: '"$SENT_KEY"
    echo '    pull_policy: missing'
  } > "$1/sentinelprobe/compose.yaml"
  printf '%s\t%s\n' "$SENT_KEY" '# fixture: the only sentinel ref in this copy' \
    >> "$1/docs/image-pins.lock"
}

# 11. no host supplied: the sentinel pin is NOT PROBED, said out loud, and the run
#     PASSES. Both halves matter — failing is the bug being fixed, and passing
#     silently would turn a skip into a green light.
d="$(fresh)"; plant_sentinel "$d"; mkstub "$d"; : > "$d/calls.log"
code="$(STUB_LOG="$d/calls.log" run "$d" --online)"
expect "--online with no host supplied PASSES (sentinel not probed)" pass "$code"
grep -q "NOT PROBED" /tmp/pinout.$$ \
  && echo "         (said which pins were not probed, and why)" \
  || echo "         MISSING the not-probed note"
grep -q "registry.invalid" "$d/calls.log" 2>/dev/null \
  && echo "         BAD: the sentinel WAS handed to the registry probe" \
  || echo "         (the sentinel never reached the probe — the bug is gone)"
grep -q "3.12-slim" "$d/calls.log" \
  && echo "         (the probeable pins still were probed)" \
  || echo "         MISSING the real probes"
# --quiet must not bury it: a skip that only shows in chatty mode is a silent skip.
code="$(STUB_LOG="$d/calls.log" run "$d" --online --quiet)"
code_q="$code"
if [ "$code_q" = 0 ] && grep -q "NOT PROBED" /tmp/pinout.$$; then
  PASS=$((PASS+1)); printf '  %sok%s   --quiet still reports the not-probed pins\n' "$GREEN" "$OFF"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  --quiet hid the not-probed pins\n' "$RED" "$OFF"
fi
rm -rf "$d"

# 12. host supplied: the probe goes to THAT host, with the digest the TREE pins.
#     Both halves are the fix: expanding the host is what makes the documented slot
#     procedure possible, and NOT expanding the digest is what keeps a re-pointed
#     pin red regardless of what the environment happens to say.
d="$(fresh)"; plant_sentinel "$d"; mkstub "$d"; : > "$d/calls.log"
code="$(TEST_SENTINEL_REGISTRY=mirror.example.net:5000 STUB_LOG="$d/calls.log" run "$d" --online)"
expect "--online with the host supplied PASSES" pass "$code"
grep -qxF "mirror.example.net:5000/test/sentinel $SENT_DIG" "$d/calls.log" \
  && echo "         (probed the supplied host with the pinned fixture digest)" \
  || echo "         BAD: did not probe mirror.example.net:5000/test/sentinel with the tree digest"
grep -q "registry.invalid" "$d/calls.log" \
  && echo "         BAD: the sentinel was still probed as well" \
  || echo "         (the sentinel default was not probed — the host won)"
# An env-supplied DIGEST must not move the probe: check E asks what the tree pins.
: > "$d/calls.log"
code="$(VERISIM_IMAGE_DIGEST=sha256:aeb119a8ad1082e112396b9fad60e83419318dfe6bd84ecccf99f6339a169cfc \
        STUB_LOG="$d/calls.log" run "$d" --online)"
if [ "$code" = 0 ] && grep -q "docker.io/smiti/verisim-grocery $VDIGEST" "$d/calls.log" \
   && ! grep -q "aeb119a8ad10" "$d/calls.log"; then
  PASS=$((PASS+1)); printf '  %sok%s   an exported digest does not move what check E probes\n' "$GREEN" "$OFF"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  the exported digest changed the probe target\n' "$RED" "$OFF"
fi
rm -rf "$d"

# 13. a wrong digest at a supplied host goes RED, and the probe is why. The compose
#     AND lock are edited together, so check D cannot see it — only asking the
#     registry can, which is precisely what supplying a host buys.
OTHER=sha256:aeb119a8ad1082e112396b9fad60e83419318dfe6bd84ecccf99f6339a169cfc
d="$(fresh)"; plant_sentinel "$d"; mkstub "$d"; : > "$d/calls.log"
sed -i "s|test/sentinel@$SENT_DIG|test/sentinel@$OTHER|" \
  "$d/sentinelprobe/compose.yaml" "$d/docs/image-pins.lock"
code="$(TEST_SENTINEL_REGISTRY=mirror.example.net:5000 STUB_LOG="$d/calls.log" \
        STUB_FAIL="mirror.example.net:5000/test/sentinel@$OTHER" run "$d" --online)"
expect "--online FAILS on a re-pointed digest at a supplied host" fail "$code"
grep -q "does NOT resolve" /tmp/pinout.$$ \
  && echo "         (named the digest the registry does not serve)" \
  || echo "         MISSING the does-NOT-resolve diagnosis"
rm -rf "$d"

# 14. a REAL host that will not answer is still a failure, never a skip. The sentinel
#     test is on a reserved `.invalid` name only; a broken slot must not be able to
#     disguise itself as "registry supplied per slot".
d="$(fresh)"; plant_sentinel "$d"; mkstub "$d"; : > "$d/calls.log"
code="$(TEST_SENTINEL_REGISTRY=no-such-registry.example.test STUB_LOG="$d/calls.log" \
        STUB_FAIL="no-such-registry.example.test/test/sentinel@$SENT_DIG" \
        run "$d" --online)"
expect "--online FAILS when a supplied host does not serve the pin" fail "$code"
grep -q "NOT PROBED" /tmp/pinout.$$ \
  && echo "         BAD: reported a broken slot as not-probed" \
  || echo "         (a broken host is a failure, not a sentinel)"
rm -rf "$d"

# --- the doc's Current-state table vs the lock (t_c5efef3b) -------------------
# docs/image-pins.md §"Current state" is the human-facing summary of
# docs/image-pins.lock, and nothing compared the two until cases 15-17 existed: the
# table sat THREE RELEASES behind the lock (verisim-grocery 39f53c44… while the lock
# named f05528c1…) and omitted the python:3.12-slim row entirely. Both were found by
# hand during a review (t_ff9a299e), not by a gate. verify-image-pins.sh cannot own
# this check — it compares the lock to the compose files, and a doc typo must not
# fail the pin gate — so the assertion lives with the offline suite.
#
# Both sides are reduced the way verify-image-pins.sh reduces a ref: every
# ${VAR:-default} group becomes its default, and a table row's leading `$VAR/` form
# is normalised to the same token as a lock key's `${VAR:-default}/` form, because
# both name a slot-supplied registry. Since 261219 every live row names its registry
# literally (the registry-prefix indirection was retired, t_18b938c5), so that
# normalisation is fixture-only. Only the first TWO cells of a row are read, so a
# version clause like `(1.3.9)` or an explanatory sentence in a later cell cannot
# break the parse. Every failure names the offending row and both digest prefixes.
_tvl_reduce() { # ${VAR:-default} / ${VAR-default} groups -> their default
  local s="$1" prev="" i=0
  while [ "$s" != "$prev" ] && [ "$i" -lt 8 ]; do
    prev="$s"
    s="$(printf '%s' "$s" | sed -E 's/\$\{[A-Za-z_][A-Za-z0-9_]*:?-([^}]*)\}/\1/g')"
    i=$((i+1))
  done
  printf '%s' "$s"
}

_tvl_key() { # <repo text from a table cell or a lock key> -> comparable repo key
  # The doc may write a slot-supplied registry as the short indirection ($VAR/…)
  # while the lock writes ${VAR:-default}/… . Both name the same pin, so the leading
  # variable segment is replaced by ONE token that keeps the variable's NAME: the
  # doc and the record must still agree on WHICH indirection is used (naming a
  # different variable is a divergence, not a synonym). A literal registry is not
  # equated with that token either. Since 261219 every live row is literal (the
  # registry-prefix indirection was retired, t_18b938c5); this stays for fixtures
  # and for any future leading interpolation. Whether the group carries a default
  # is verify-image-pins.sh's check D, not this one: here the question is only
  # whether the two documents say the same thing.
  local s="$1" var
  # shellcheck disable=SC2016  # the `$` in these case patterns is literal text
  case "$s" in
    '${'*'}/'*)
      # The name is the leading identifier run: a bracket expression cannot carry
      # the `}` (bash ends the expansion at it), so strip from the first non-name
      # character instead. Handles ${VAR} and ${VAR:-default} alike.
      var="${s#\$\{}"; var="${var%%[!A-Za-z0-9_]*}"
      s="<reg:${var}>/${s#*\}/}" ;;
    '$'*'/'*)
      var="${s#\$}"; var="${var%%[!A-Za-z0-9_]*}"
      s="<reg:${var}>/${s#*/}" ;;
  esac
  s="$(_tvl_reduce "$s")"
  case "$s" in
    *'$'*) return 1 ;;   # an interpolation this cannot place (not a leading prefix)
  esac
  printf '%s' "$s"
}

table_vs_lock() { # <dir>; 0 = the Current-state table and the lock agree BOTH ways
  # `local a="$1" b="$a/…"` would expand $a before the local assignment lands (and
  # under `set -u` that is an unbound-variable abort), so assign on separate lines.
  local dir="$1"
  local doc="$dir/docs/image-pins.md" lock="$dir/docs/image-pins.lock"
  local rowf="/tmp/tvl-rows.$$" lockf="/tmp/tvl-lock.$$"
  local bad=0 rows=0 entries=0 key hex tname repo lhex n k
  : > "$rowf"; : > "$lockf"

  if [ ! -f "$doc" ]; then
    echo "TABLE-VS-LOCK: FAIL — $dir/docs/image-pins.md is missing, so the table it carries cannot be compared"
    rm -f "$rowf" "$lockf"; return 1
  fi
  if [ ! -f "$lock" ]; then
    echo "TABLE-VS-LOCK: FAIL — $dir/docs/image-pins.lock is missing, so there is nothing to compare the table to"
    rm -f "$rowf" "$lockf"; return 1
  fi

  # Table rows, first two cells only: <key> TAB <12-hex prefix> TAB <repo as written>
  while IFS=$'\t' read -r tname tpin; do
    [ -n "$tname" ] || continue
    tname="${tname//\`/}"; tpin="${tpin//\`/}"
    hex="${tpin%%[!0-9a-f]*}"
    if ! key="$(_tvl_key "$tname")"; then
      echo "TABLE-VS-LOCK: FAIL — the table row '$tname' cannot be reduced (an interpolation that is not a leading registry prefix)"
      bad=$((bad+1)); continue
    fi
    printf '%s\t%s\t%s\n' "$key" "${hex:0:12}" "$tname" >> "$rowf"
    rows=$((rows+1))
  done < <(awk -F'|' '
      /^## Current state/ { on=1; next }
      on && /^## / { exit }
      on && /^\|/ {
        name=$2; pin=$3
        gsub(/^[ \t]+/, "", name); gsub(/[ \t]+$/, "", name)
        gsub(/^[ \t]+/, "", pin);  gsub(/[ \t]+$/, "", pin)
        if (name == "image" || name ~ /^-+$/) next
        print name "\t" pin
      }' "$doc")

  # Lock entries, comments stripped: <key> TAB <12-hex prefix> TAB <repo as written>
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    repo="${k%@sha256:*}"
    hex="${k##*@sha256:}"
    if ! key="$(_tvl_key "$repo")"; then
      echo "TABLE-VS-LOCK: FAIL — the lock entry '$repo' cannot be reduced (an interpolation that is not a leading registry prefix)"
      bad=$((bad+1)); continue
    fi
    printf '%s\t%s\t%s\n' "$key" "${hex:0:12}" "$repo" >> "$lockf"
    entries=$((entries+1))
  done < <(sed -E 's/[[:space:]]*#.*$//; s/[[:space:]]+$//' "$lock" | grep -E '@sha256:' || true)

  # A vacuous green is the defect this whole file exists to prevent: nothing parsed
  # means nothing was compared, and that must be red, not quiet.
  if [ "$rows" -eq 0 ] || [ "$entries" -eq 0 ]; then
    echo "TABLE-VS-LOCK: FAIL — parsed $rows table row(s) / $entries lock entr(ies) from $dir; nothing was compared"
    rm -f "$rowf" "$lockf"; return 1
  fi

  # Forward: every table row matches exactly one lock entry, digest included.
  while IFS=$'\t' read -r key hex tname; do
    n="$(awk -F'\t' -v k="$key" '$1 == k' "$lockf" | wc -l | tr -d ' ')"
    if [ "$n" -eq 0 ]; then
      echo "TABLE-VS-LOCK: FAIL — the table row '$tname' has no lock entry ($key)"
      bad=$((bad+1))
    elif [ "$n" -gt 1 ]; then
      echo "TABLE-VS-LOCK: FAIL — the table row '$tname' matches $n lock entries ($key)"
      bad=$((bad+1))
    else
      lhex="$(awk -F'\t' -v k="$key" '$1 == k {print $2; exit}' "$lockf")"
      if [ "$hex" != "$lhex" ]; then
        echo "TABLE-VS-LOCK: FAIL — MISMATCH for '$tname': table ${hex:-<no 12-hex digest>}… vs lock $lhex…"
        bad=$((bad+1))
      fi
    fi
  done < "$rowf"

  # Reverse: every lock entry has exactly one table row. The missing python row is
  # why presence is asserted, not just the digest of the rows that happen to exist.
  while IFS=$'\t' read -r key hex repo; do
    n="$(awk -F'\t' -v k="$key" '$1 == k' "$rowf" | wc -l | tr -d ' ')"
    if [ "$n" -eq 0 ]; then
      echo "TABLE-VS-LOCK: FAIL — the lock entry '$repo' ($hex…) has no table row in docs/image-pins.md §Current state"
      bad=$((bad+1))
    elif [ "$n" -gt 1 ]; then
      echo "TABLE-VS-LOCK: FAIL — $n table rows match the lock entry '$repo' ($key)"
      bad=$((bad+1))
    fi
  done < "$lockf"

  rm -f "$rowf" "$lockf"
  if [ "$bad" -eq 0 ]; then
    echo "TABLE-VS-LOCK: OK — $rows table rows / $entries lock entries, 0 disagreements"
    return 0
  fi
  echo "TABLE-VS-LOCK: FAIL — $bad disagreement(s) between docs/image-pins.md §Current state and docs/image-pins.lock"
  return 1
}

# --- 15. the Current-state table IS the lock, both directions -----------------
d="$(fresh)"
if out="$(table_vs_lock "$d")"; then
  PASS=$((PASS+1)); printf '  %sok%s   Current-state table matches the lock (%s)\n' \
    "$GREEN" "$OFF" "${out#TABLE-VS-LOCK: OK — }"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  the Current-state table disagrees with the lock on an unmodified tree\n' "$RED" "$OFF"
  printf '%s\n' "$out" | sed 's/^/        /'
fi
rm -rf "$d"

# --- 16. a table row left on the OLD digest FAILS naming the row --------------
# This IS the drift found by hand: the grocery row named 39f53c44… for three
# releases while the lock named a newer digest. Nothing caught it, so it is a case
# now. The planted digest is the row's CURRENT one, so this case keeps asking the
# question when the pin moves again (a stale literal here would make the plant a
# no-op and pass without testing anything).
d="$(fresh)"
# shellcheck disable=SC2016  # the sed expression is deliberately single-quoted
plant "$d/docs/image-pins.md" 's|`a0c5cc8212e6|`39f53c449f3b|'
# `out="$(…)"` on its own line takes table_vs_lock's rc, and a caller running
# with `set -e` (GitHub Actions runs every `run:` block as `bash -e {0}`) would
# abort HERE — before the case can count itself, let alone print. The expected
# result of this case is a non-zero return, so capture it in the `if`.
if out="$(table_vs_lock "$d")"; then code=0; else code=$?; fi
if [ "$code" != 0 ] && grep -q 'MISMATCH for .*verisim-grocery.*table 39f53c449f3b' <<< "$out"; then
  PASS=$((PASS+1)); printf '  %sok%s   a stale table digest FAILS naming the row (exit %s)\n' "$GREEN" "$OFF" "$code"
  printf '%s\n' "$out" | grep 'MISMATCH for' | sed 's/^/         /'
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  a stale table digest was not caught (exit %s)\n' "$RED" "$OFF" "$code"
  printf '%s\n' "$out" | sed 's/^/        /'
fi
rm -rf "$d"

# --- 17. a lock entry with NO table row FAILS naming the missing entry --------
# The other half of the drift: the python:3.12-slim row was absent from the table
# entirely, so a reader of the doc saw six images where the record holds seven.
d="$(fresh)"
# shellcheck disable=SC2016  # the sed ADDRESS is deliberately single-quoted
plant "$d/docs/image-pins.md" '/^| `python:3\.12-slim` |/d'
# Same `set -e` trap as case 16: this case EXPECTS table_vs_lock to return 1.
if out="$(table_vs_lock "$d")"; then code=0; else code=$?; fi
if [ "$code" != 0 ] && grep -q "the lock entry 'python:3.12-slim'" <<< "$out"; then
  PASS=$((PASS+1)); printf '  %sok%s   a lock entry with no table row FAILS naming it (exit %s)\n' "$GREEN" "$OFF" "$code"
  printf '%s\n' "$out" | grep 'has no table row' | sed 's/^/         /'
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  a missing table row was not caught (exit %s)\n' "$RED" "$OFF" "$code"
  printf '%s\n' "$out" | sed 's/^/        /'
fi
rm -rf "$d"

# --- 18. a slot-local pin is ASSERTED on its own, not ignored ------------------
# A line marked `[slot-local host=… container=…]` records a container a slot runs
# that the deploy tree does not own (docs/image-pins.md → "Slot-local pins"). The
# checker must assert it (not skip it) and must NOT call it a stale record for
# having no compose file in the tree — a silent skip is the failure class this
# whole file exists to prevent.
d="$(fresh)"; code="$(run "$d")"
expect "a slot-local lock line passes offline on the unmodified tree" pass "$code"
if grep -qF "slot-local pin $SLOT_REPO@$SLOT_HEX" /tmp/pinout.$$; then
  PASS=$((PASS+1)); printf '  %sok%s   the slot-local pin is asserted by name (%s@%s…)\n' \
    "$GREEN" "$OFF" "$SLOT_REPO" "$SLOT_HEX"
else
  FAIL=$((FAIL+1)); printf '  %sBAD%s  no slot-local assertion printed for %s@%s…\n' \
    "$RED" "$OFF" "$SLOT_REPO" "$SLOT_HEX"
fi
if grep -qF "records $SLOT_REPO but no compose file pins it" /tmp/pinout.$$; then
  FAIL=$((FAIL+1)); printf '  %sBAD%s  the slot-local pin was called a stale record (no compose file)\n' "$RED" "$OFF"
else
  PASS=$((PASS+1)); printf '  %sok%s   the slot-local pin is not judged as a stale lock entry\n' "$GREEN" "$OFF"
fi
rm -rf "$d"

# --- 19. a slot-local marker missing container= FAILS --------------------------
# The marker is the checker's only handle on which container to read back off the
# slot; without container= the pin is recorded but never verifiable.
d="$(fresh)"
plant "$d/docs/image-pins.lock" "${SLOT_LINE_NO}s/container=/ctr=/"
code="$(run "$d")"
expect "a slot-local line with no container= in its marker fails" fail "$code"
grep -qF "is missing host= or container= in its [slot-local" /tmp/pinout.$$ \
  && echo "         (named the malformed marker)" \
  || echo "         MISSING the malformed-marker diagnosis"
rm -rf "$d"

# --- 20. a slot-local digest that is not 64 hex chars FAILS ---------------------
d="$(fresh)"
plant "$d/docs/image-pins.lock" "${SLOT_LINE_NO}s/@sha256:[0-9a-f]*/@sha256:deadbeef/"
code="$(run "$d")"
expect "a slot-local digest that is not 64 hex fails" fail "$code"
grep -qF "slot-local lock entry $SLOT_REPO digest is not 64 hex chars" /tmp/pinout.$$ \
  && echo "         (named the bad digest)" \
  || echo "         MISSING the bad-digest diagnosis"
rm -rf "$d"

rm -f /tmp/pinout.$$ /tmp/tvl-rows.$$ /tmp/tvl-lock.$$

# --- 21-27. --host: the site-local .env pin must be PRESENT and AGREE ----------
# t_61dba14b. On 2026-12-29 a re-provision of prod/109 wiped
# verisim-grocery/.env's VERISIM_IMAGE_DIGEST. Through the whole unpinned window
# `verify-image-pins.sh --online --host root@192.168.3.9` printed PASS (60
# assertions) because the compose default equals the reviewed pin: check F read
# the running container, saw the tree pin, and was satisfied. The site-local pin
# exists so a tracked fallback bump cannot move the slot; with it absent the next
# bump would move the slot with no alarm. Check G now asks the slot's `.env` for
# the variable the interpolated ref names, so the cleared state is red.
#
# A stub ssh answers as a slot would: `docker version` succeeds, `{{.Image}}`
# returns the digest each fixture compose file pins (so checks F pass), and the
# compose working_dir label points at a throwaway slot tree whose
# verisim-grocery/.env each case rewrites. The only variable under test is the
# `.env` pin.
WORK="$(mktemp -d)"
STUBBIN="$WORK/bin"; mkdir -p "$STUBBIN"
SLOTDIR="$WORK/slot"; mkdir -p "$SLOTDIR/verisim-grocery"
IMGMAP="$WORK/images.map"
d="$(fresh)"

# Container-name -> pinned-digest map for the fixture copy, derived the way check
# F derives the container (service block's container_name, else the service key)
# and reduced the way verify-image-pins.sh reduces the image ref. Every plant is
# unnecessary here: this is a fixture reader, not a pin edit.
_digest_map() { # <root> <outfile>
  : > "$2"
  local f
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    awk -v OFS=' ' '
      function reduce(s) {
        while (match(s, /\$\{[A-Za-z_][A-Za-z0-9_]*(:-|-)[^}]*\}/)) {
          grp = substr(s, RSTART, RLENGTH)
          sub(/^\$\{[A-Za-z_][A-Za-z0-9_]*(:-|-)/, "", grp)
          sub(/\}$/, "", grp)
          s = substr(s, 1, RSTART - 1) grp substr(s, RSTART + RLENGTH)
        }
        return s
      }
      {
        line = $0; sub(/[[:space:]]*#.*$/, "", line)
        if (line ~ /^  [A-Za-z0-9_.-]+:[[:space:]]*$/) {
          svc = line; sub(/^  /, "", svc); sub(/:[[:space:]]*$/, "", svc); cname = svc
        }
        if (line ~ /^[[:space:]]+container_name:/) {
          v = line; sub(/^[[:space:]]*container_name:[[:space:]]*/, "", v)
          gsub(/[[:space:]]/, "", v); cname = v
        }
        if (line ~ /^[[:space:]]*image:/) {
          ref = line; sub(/^[[:space:]]*image:[[:space:]]*/, "", ref)
          if (ref ~ /@/) {
            ref = reduce(ref); dig = ref; sub(/.*@/, "", dig)
            if (dig ~ /^sha256:[0-9a-f]+$/) print cname, dig
          }
        }
      }' "$f"
  done < <(find "$1" \( -name 'compose.yaml' -o -name 'docker-compose*.yml' \
                     -o -name 'docker-compose*.yaml' \) -type f \
                 -not -path '*/.git/*' -not -path '*/logs/*' \
                 -not -path '*/_backups/*' | sort) >> "$2"
}
_digest_map "$d" "$IMGMAP"
if [ ! -s "$IMGMAP" ]; then
  FAIL=$((FAIL+1)); printf '  %sBAD%s  could not derive the fixture container/digest map\n' "$RED" "$OFF"
fi

cat > "$STUBBIN/ssh" <<'SSH'
#!/usr/bin/env bash
# Stand-in for ssh to a slot: docker version answers, `{{.Image}}` answers from
# the fixture map, the working-dir label points at the case's slot tree, and any
# other remote command (the .env key read) runs locally against that tree.
cmd="${!#}"
case "$cmd" in
  'docker version --format "{{.Server.Version}}"')
    echo 29.9.3 ; exit 0 ;;
  "docker inspect --format '{{.Image}}' "*)
    cn="${cmd##* }"; v=""
    if [ -s "${STUB_IMAGES:-/dev/null}" ]; then
      v="$(awk -v c="$cn" '$1 == c {print $2; exit}' "$STUB_IMAGES")"
    fi
    printf '%s\n' "$v" ;;
  "docker inspect --format '{{index .Config.Labels "*)
    cn="${cmd##* }"
    printf '%s/%s\n' "${STUB_SLOTDIR:-/nonexistent}" "$cn" ;;
  *)
    bash -c "$cmd" ;;
esac
SSH
chmod +x "$STUBBIN/ssh"

run_host() { # [args passed to verify-image-pins.sh after --host]
  PATH="$STUBBIN:$PATH" STUB_SLOTDIR="$SLOTDIR" STUB_IMAGES="$IMGMAP" \
    bash "$d/e2e-testing/verify-image-pins.sh" --repo "$d" --host root@stub-slot "$@" \
    >/tmp/pinout.$$ 2>&1
  echo $?
}

# 21. the healthy state: an active .env pin equal to the reviewed tree pin.
printf 'VERISIM_IMAGE_DIGEST=%s\n' "$VDIGEST" > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with an active matching .env pin PASSES" pass "$code"
grep -qF "slot root@stub-slot (verisim-grocery): site-local .env pin VERISIM_IMAGE_DIGEST=" /tmp/pinout.$$ \
  && echo "         (asserted the site-local .env pin on the stub slot)" \
  || echo "         MISSING the site-local .env pin assertion"

# 22. THE ACCEPTANCE CASE: pin cleared (commented out), running digest == the
#     compose fallback == the tree pin. Check F is satisfied; check G must fail
#     naming the slot and saying "no .env pin".
printf '# VERISIM_IMAGE_DIGEST=%s\nOTHER_KEY=x\n' "$VDIGEST" > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with a COMMENTED-OUT .env pin (running == fallback) FAILS" fail "$code"
grep -qF "no .env pin" /tmp/pinout.$$ \
  && echo "         (said 'no .env pin')" \
  || echo "         MISSING the no-.env-pin diagnosis"
grep -qF "slot root@stub-slot (verisim-grocery): no .env pin" /tmp/pinout.$$ \
  && echo "         (named the slot: host + stack)" \
  || echo "         MISSING the slot name in the no-.env-pin line"

# 23. an EMPTY assignment is the same as no pin: `${VAR:-default}` treats empty
#     as unset, so compose silently falls back to the default.
printf 'VERISIM_IMAGE_DIGEST=\n' > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with an EMPTY .env pin FAILS (compose falls back)" fail "$code"
grep -qF "no .env pin" /tmp/pinout.$$ \
  && echo "         (empty value reported as no .env pin)" \
  || echo "         MISSING the no-.env-pin diagnosis"

# 24. no .env at all (the re-provision writes a fresh tree without one).
rm -f "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with NO .env file FAILS naming the absent pin" fail "$code"
grep -qF "no .env pin" /tmp/pinout.$$ \
  && echo "         (missing file reported as no .env pin)" \
  || echo "         MISSING the no-.env-pin diagnosis"

# 25. pin present and well-formed but DISAGREEING with the reviewed tree pin.
#     The running container still matches the tree pin, so only check G can see it.
printf 'VERISIM_IMAGE_DIGEST=%s\n' "$REPIN" > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with a DISAGREEING .env pin FAILS" fail "$code"
grep -qF "site-local .env pin VERISIM_IMAGE_DIGEST disagrees with the reviewed tree pin" /tmp/pinout.$$ \
  && echo "         (named the disagreement between .env and the record)" \
  || echo "         MISSING the disagreement diagnosis"
grep -qF "RUNS DIFFERENT BYTES" /tmp/pinout.$$ \
  && echo "         BAD: running container should still match the fallback pin here" \
  || echo "         (check F still passed — the disagreement is what check G caught)"

# 26. a malformed pin value: compose cannot resolve a valid image.
printf 'VERISIM_IMAGE_DIGEST=not-a-digest\n' > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with a MALFORMED .env pin FAILS" fail "$code"
grep -qF "is not a sha256:<64 hex> digest" /tmp/pinout.$$ \
  && echo "         (named the malformed digest)" \
  || echo "         MISSING the malformed-digest diagnosis"

# 27. a double-quoted value is a valid compose .env spelling and must pass.
printf 'VERISIM_IMAGE_DIGEST="%s"\n' "$VDIGEST" > "$SLOTDIR/verisim-grocery/.env"
code="$(run_host)"
expect "--host with a QUOTED matching .env pin PASSES" pass "$code"

rm -rf "$WORK" "$d"

rm -f /tmp/pinout.$$ /tmp/tvl-rows.$$ /tmp/tvl-lock.$$
echo
if [ "$FAIL" = 0 ]; then
  printf 'PIN NEGATIVE TESTS: PASS (%d cases)\n' "$PASS"
  exit 0
else
  printf 'PIN NEGATIVE TESTS: FAIL (%d of %d cases failed)\n' "$FAIL" "$((PASS+FAIL))"
  exit 1
fi
