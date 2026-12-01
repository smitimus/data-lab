#!/usr/bin/env bash
# The verisim-grocery image pin, checked against the RECORD (off-guest, no docker).
#
# Why this test exists: `smiti/verisim-grocery:latest` is not a version. On 2026-09-21
# dev (106) and test (107) ran that same tag with different bytes — dev a 07:45 build
# that serves online.orders/order_items/order_events and pos.returns/return_items, test
# the three-week-old 1.3.2 that serves none of them — so 5 of the 32 relations
# grocery_complete_pipeline ingests were unservable, the readiness sensor held the run,
# and from outside it read as a hang (t_9f544379). The same class had already cost us a
# minio `:latest` namespace that went unpullable.
#
# The fix was to stop treating a tag as a version: pin the image by digest (or a dated
# tag), so the record alone decides which code a fresh slot gets. Since 261025 that pin is
# NOT in the tracked file — a slot's live digest lives in the gitignored verisim-grocery/.env,
# written by pin-image.sh, and compose.yaml keeps only the `${VERISIM_IMAGE_DIGEST:-sha256:…}`
# fallback (t_66647bbd: `git reset --hard` reverted a tracked pin, and the next `compose up`
# silently started an older image).
#
# What this test checks on that RECORD: it reads the raw `image:` line and holds the reference
# to immutable bytes. It goes red on a bare floating tag (the rolling names in the case list
# below — `:alpine` and `:lts` are NOT on that list and read as named tags), on a LITERAL
# `@sha256:…` that is not 64 hex, and on the `${VERISIM_IMAGE_DIGEST:-…}` interpolation
# itself: the default is extracted — what a clone with no slot `.env` actually pulls — and
# must be `sha256:` + exactly 64 hex. Until t_d42ea36c that extraction did not exist: the
# interpolated ref matched no case, the catch-all passed it as a "named tag", and the record
# went green whatever the default said (`:-latest`, `:-sha256:nothex` and `:-sha256:<63 hex>`
# all PASSED; measured 2026-11-30 at 371bfb9). verify-image-pins.sh reduces and asserts the
# same default, and infra's app-layer.sh step 6b resolves it through `compose config --images`
# and refuses to pull a floating tag.
#
# usage: bash test-source-pin.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${1:-$(cd "$HERE/.." && pwd)}"
# Normalise the tree once, before any path is built or compared (t_02273d01).
# An operator types the shape `ls` printed — `bash test-source-pin.sh /opt/data-lab/`
# — and a raw trailing slash makes RECORD "$ROOT/verisim-grocery/compose.yaml" a
# DOUBLE-slash path while `find "$ROOT"` prints single-slash ones: the file still
# opens (so the `exists` check passed), but the dupes loop's `[ "$f" != "$RECORD" ]`
# never excluded the record and reported it as a duplicate of itself — a clean tree
# scoring 1 of 6. Same guard as test-accepted-sockets.sh / verify-image-pins.sh,
# except the message names the path as TYPED (the `ROOT="$(…)" ||` form blanks it
# first, so those two report "bad tree ''" and name nothing).
CANON="$(cd "$ROOT" 2>/dev/null && pwd)" || { echo "test-source-pin: bad tree '$ROOT'" >&2; exit 2; }
ROOT="$CANON"
RECORD="$ROOT/verisim-grocery/compose.yaml"
SOURCE_SERVICE="verisim-grocery"

FAILS=0
CHECKS=0
check() {    # check <label> <result: 0 = ok>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() { # check_eq <label> <got> <want>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then echo "  ok   $1"; else echo "  BAD  $1 (got '$2', want '$3')"; FAILS=$((FAILS + 1)); fi
}

image_line() { # path -> the `image:` value of the file's first service
  grep -m1 -E '^[[:space:]]*image:' "$1" 2>/dev/null | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*$//'
}

digest_checks() { # digest_checks <digest> -> the two assertions a pinned digest gets
  # One place, so a literal `repo@sha256:…` and the `${VERISIM_IMAGE_DIGEST:-sha256:…}`
  # default are held to the same bar and read the same on the console.
  case "$1" in
    sha256:*) check "the record pins by digest ($1)" 0 ;;
    *)        check "the record's digest is a sha256:… value (got '$1')" 1 ;;
  esac
  check_eq "the digest is 64 hex characters" \
    "$(printf '%s' "${1#sha256:}" | tr -cd '0-9a-f' | wc -c | tr -d ' ')" "64"
}

echo "=== verisim-grocery source pin"
echo "record: $RECORD"
echo

if [ ! -f "$RECORD" ]; then
  check "$RECORD exists" 1
  echo
  echo "SOURCE PIN TESTS: FAIL ($FAILS of $CHECKS assertions)"
  exit 1
fi
check "$RECORD exists" 0

REF="$(image_line "$RECORD")"
echo "  pinned reference: ${REF:-<none>}"

# --- 1. the reference must name immutable bytes ------------------------------
# a digest is immutable by construction; a versioned tag is acceptable because
# publishing under it is a release; `latest` (and the other rolling names) are not.
case "$REF" in
  # The record's real shape since 261025: `…@${VERISIM_IMAGE_DIGEST:-sha256:<64 hex>}`. The
  # `@sha256:` case below matches literal text only, so this ref used to fall through to the
  # catch-all as a "named tag" (t_d42ea36c). Reduce it to its `:-` default — the value a clone
  # with no slot `.env` gets, i.e. what the record alone decides — and hold that to the same
  # two assertions a literal digest gets.
  #   `##*@` takes the group AFTER the last `@`, not the first `:-` in the ref: the ref opens
  #   with `${VERISIM_IMAGE_PREFIX:-docker.io/smiti}`, whose default is a registry, not a digest.
  *'@${'*':-'*'}'*)
    DIGEST="${REF##*@}"      # ${VERISIM_IMAGE_DIGEST:-sha256:…}
    DIGEST="${DIGEST#*:-}"   # sha256:…}
    DIGEST="${DIGEST%%\}*}"  # sha256:…
    digest_checks "$DIGEST"
    ;;
  *@sha256:*)
    digest_checks "${REF#*@}"
    ;;
  *:latest|*:stable|*:main|*:master|*:edge|*:dev|*:nightly)
    check "the record pins $SOURCE_SERVICE to a floating tag ('$REF') — a tag is not a version" 1
    echo "       dev and test came apart on exactly this: same tag, different bytes, 5 stalled"
    echo "       ingest tasks. Pin a digest (repo@sha256:…) or a dated/versioned tag."
    ;;
  *)
    check "the record pins $SOURCE_SERVICE to a named tag ('$REF')" 0
    echo "       a versioned tag is a release; keep it moving only by publishing, never by retagging"
    ;;
esac

# --- 2. `compose up` must not chase a manifest the host already satisfies -----
# A digest pin that is only on the fleet (built and side-loaded, never published) is
# still the right pin: the bytes are what matters. `pull_policy: missing` is what keeps
# `compose up` from trying to fetch a registry manifest that does not exist.
if grep -qE '^[[:space:]]*pull_policy:[[:space:]]*missing[[:space:]]*$' "$RECORD"; then
  check "the record sets pull_policy: missing for the pinned stack" 0
else
  check "the record sets pull_policy: missing (so a locally-held digest pin is usable offline)" 1
fi

# --- 3. no other edit may reuse this stack's name for a different image -------
# The stack list is the RECORD, and test output is not on it. Several e2e tests
# render throwaway stacks under e2e-testing/logs/ — gitignored (.gitignore's
# `logs/`) and kept for post-mortem, not cleaned up — and
# test-secret-defaults-slot-aware.sh alone renders nine of them plus archives.
# An unfiltered scan therefore saw five extra claims on container_name:
# verisim-grocery from trees no `compose up` will ever read: this test was green
# alone and red after its neighbours in the suite sweep (t_938bd61e).
#
# `_backups` is the same class, one step further from the repo (t_d4393d2d): a
# credential rotation copies whole stacks aside ON THE SLOT
# (`_backups/cred-rotation-<tag>/compose.yaml`) — untracked output, slot-only, and
# invisible to a bare checkout, so a clean worktree could not reproduce what a slot
# showed. The walk read 10 stacks against the 9 stack directories on disk and the
# `FOUND == ONDISK` assertion below went red for output being audited as a stack.
# OUTPUT_DIRS is the ONE list of output directories: the prune and the message
# below both read it, so a new output directory is one word here. What the prune
# drops is PRINTED BY NAME — a silent exclusion is how a scan comes to read the
# wrong set without anyone noticing.
#
# The equality is still `FOUND == ONDISK`, deliberately: the top-level
# `*/compose.yaml` count is the number of stacks on disk, so an over-wide prune
# fails here instead of quietly shrinking the scan (a prune of a real stack would
# print "got '8', want '9'"). Do not relax it to a subset comparison.
OUTPUT_DIRS=(logs _backups)
compose_files() {  # compose_files <root> -> the RECORD only, output dirs pruned
  local root="$1" d prune=()
  for d in "${OUTPUT_DIRS[@]}"; do prune+=(-not -path "*/$d/*"); done
  find "$root" -name 'compose.yaml' -type f -not -path '*/.git/*' "${prune[@]}" 2>/dev/null | sort
}
pruned_files() {  # pruned_files <root> -> compose.yaml on disk that compose_files dropped
  local root="$1" f listed
  listed="$(compose_files "$root")"
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    grep -qxF "$f" <<< "$listed" || printf '%s\n' "$f"
  done < <(find "$root" -name 'compose.yaml' -type f -not -path '*/.git/*' 2>/dev/null | sort)
}
STACKS="$(compose_files "$ROOT")"
ONDISK="$(cd "$ROOT" && ls -d */compose.yaml 2>/dev/null | wc -l | tr -d ' ')"
FOUND="$(printf '%s\n' "$STACKS" | grep -c . )"
PRUNED="$(pruned_files "$ROOT")"
PRUNED_COUNT="$(printf '%s\n' "$PRUNED" | grep -c . || true)"
if [ "${PRUNED_COUNT:-0}" = 0 ]; then
  echo "  excluded as output, not a stack: 0 compose.yaml (nothing under ${OUTPUT_DIRS[*]})"
else
  echo "  excluded as output, not a stack: ${PRUNED_COUNT} compose.yaml under ${OUTPUT_DIRS[*]}"
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    printf '    %s\n' "${f#"$ROOT"/}"
  done <<< "$PRUNED"
fi
check "the tree carries stacks at all ($ONDISK stack directories on disk)" \
  "$([ "${ONDISK:-0}" -ge 1 ] && echo 0 || echo 1)"
check_eq "the scan sees every stack on disk (output pruned: ${OUTPUT_DIRS[*]}; nothing else)" \
  "$FOUND" "$ONDISK"
DUPES=""
while IFS= read -r f; do
  [ -n "$f" ] && [ "$f" != "$RECORD" ] || continue
  grep -qE "^[[:space:]]*container_name:[[:space:]]*${SOURCE_SERVICE}[[:space:]]*$" "$f" \
    && DUPES="${DUPES}${DUPES:+$'\n'}$f"
done <<< "$STACKS"
check_eq "only one stack claims container_name: $SOURCE_SERVICE" "${DUPES:-}" ""

# 4. report the other floating tags (same class, other stacks) ------------
# Not a failure: these are upstream images whose releases are not part of a data
# contract. Printed because the class has bitten twice and the list is what a
# future pinning pass would start from.
#
# 261001 (t_c7a88c03): this stack is no longer on the floating list — dockhand and
# homepage were pinned by digest the same day, and minio by t_fb328b0c. The
# repo-wide check that now owns that job is `verify-image-pins.sh` (it also proves
# each pin against docs/image-pins.lock and, with --online/--host, against the
# registry and the running slot). This script is kept for the verisim-specific
# data-contract assertions above, which verify-image-pins.sh does not make.
echo
echo "  other stacks, for the record:"
FLOATING=0
while IFS= read -r f; do
  [ -n "$f" ] || continue
  r="$(image_line "$f")"
  case "$r" in
    *:latest) printf '    floating  %-34s %s\n' "${f#$ROOT/}" "$r"; FLOATING=$((FLOATING + 1)) ;;
    *)        printf '    pinned    %-34s %s\n' "${f#$ROOT/}" "$r" ;;
  esac
done <<< "$STACKS"
echo "    ($FLOATING stack(s) still on a floating tag — verisim-grocery's own pin is checked above)"

echo
if [ "$FAILS" = 0 ]; then
  echo "SOURCE PIN TESTS: PASS ($CHECKS assertions)"
  exit 0
else
  echo "SOURCE PIN TESTS: FAIL ($FAILS of $CHECKS assertions)"
  exit 1
fi
