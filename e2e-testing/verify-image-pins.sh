#!/usr/bin/env bash
# verify-image-pins.sh — make the image pins CHECKABLE, not decorative (audit H6, t_c7a88c03)
#
# WHY THIS EXISTS
# ---------------
# A digest pin in a compose file is a claim, not a fact. H6's own wording is the
# trap: "a pin that is never verified against the registry is just a slower :latest".
# The repo had three images on a floating tag and a repo-wide grep to prevent it
# coming back, but nothing that ever asked a registry what the pin actually means.
#
# So this asks, per pinned image, and distinguishes THREE states that a grep cannot:
#
#   1. PINNED, NO FLOATING TAG        the compose file names bytes, not a tag
#   2. PINNED AND REGISTRY-REACHABLE  the named digest still resolves in a registry,
#                                     so a fresh slot can rebuild from scratch
#   3. PINNED, LOCALLY-ONLY          the digest cannot be re-resolved anywhere, but
#                                     this host holds the exact bytes
#
# State 3 is a real, distinct state and NOT a failure. MinIO was in it until
# 261209: quay 401s the whole minio namespace and Docker Hub deleted it, so the
# pinned digests existed only on dev 106 and test 107. That stack is gone
# (t_2c9dfdd8) and every pin is now publicly resolvable, but the state stays in the
# taxonomy because the remedy it names — vendoring the bytes (t_03f13a8f) — is what
# a prune on a slot would still require, and this script is what notices.
#
# A grep cannot see that difference. That is the whole reason this file exists.
#
# WHAT IT VERIFIES (off-guest by default; with --host it also checks the runtime)
# ---------------------------------------------------------------------------
#   A. no `image:` line in any compose file names a floating tag
#   B. every floating tag is gone; a version tag is a warning (see the two-tier note)
#   C. every digest-pinned image has pull_policy: missing, so `compose up` on a host
#      that already holds the bytes does not chase a manifest
#   D. every digest in the record matches docs/image-pins.lock — the digest a human
#      actually reviewed. THIS is the check that makes the pin mean something.
#      Interpolated refs are compared with each `${VAR:-default}` reduced to its
#      default first — see "WHY THE DEFAULT, NOT THE TEXT" below.
#   E. every pinned digest still resolves in its registry (--online; needs network).
#      Probed at the host the ENVIRONMENT supplies when the ref is interpolated, and
#      always at the digest the TREE pins — see "WHY CHECK E EXPANDS THE HOST" below.
#      A host that is a reserved `.invalid` sentinel is reported as NOT PROBED (with a
#      count), never as a failed probe, because such a host cannot resolve by design.
#   F. with --host: the running container's image id is the pinned digest, read back
#      from docker, not read out of the compose file
#   G. with --host: when a pin's DIGEST is an interpolation (`repo@${VAR:-sha256:…}`),
#      the slot's stack `.env` must carry an ACTIVE `<VAR>` and it must equal the
#      reviewed tree pin. A cleared `.env` pin is invisible to check F whenever the
#      tree default equals the reviewed pin (today), so a re-provision that wipes
#      `.env` reads PASS — see "WHY CHECK G EXISTS" below.
#
# WHY D EXISTS — a pin nothing checks is a slower :latest
# -------------------------------------------------------
# Verified on 2026-10-01 while writing this: re-pointing dockhand's digest to a
# different VALID digest left every other check passing and the script reported
# PASS. That is the trap H6 names. A digest is only as good as the record of which
# digest was reviewed — the compose file cannot tell you that, because whoever
# changes it writes the new value into the same place the old one was.
#
# So the reviewed digests live in docs/image-pins.lock, committed, and a re-pin is
# a DIFF in that file: visible in review, attributable in `git log`, revertable.
# Bumping a pin deliberately means editing both files in one commit — which is
# precisely the "this is a real change, look at it" signal the audit asked for.
# Re-pointing only the compose file is a silent unaudited redeploy and now fails.
#
# WHY TEST OUTPUT IS NOT SCANNED
# -----------------------------
# This check walks every compose file in the tree, so a producer that renders
# throwaway stacks INTO the tree poisons it. test-secret-defaults-slot-aware.sh
# renders nine stacks per variant under the gitignored e2e-testing/logs/ (its own
# post-mortem copy), and after one run this script certified 84 image lines of
# which 60 were copies of the tree — the assertion count itself grew 25 -> 145
# (t_7b25545b). That is not red today because the copies carry the same pins, but
# it is a latent trap: the day a fixture renders a floating tag or a bad digest,
# this gate reports a pin defect that exists nowhere in the record, and `--online`
# would probe fixture refs. A directory named `logs` holds OUTPUT, never a stack
# (.gitignore ignores `logs/`), so it is pruned and the scope is asserted below
# rather than assumed — a prune that swallowed a real stack must not pass.
#
# `_backups` is the same class, one step further from the repo (t_d4393d2d): a
# credential rotation copies whole stacks aside ON THE SLOT
# (`_backups/cred-rotation-<tag>/compose.yaml`), untracked and invisible to a bare
# checkout. Here it was a WARN rather than a red, because the coverage assertion is
# subset-based: the run still read the backup as a stack (`12 compose file(s)
# scanned, 9 stack directories`) and warned about its floating redis tag. Output is
# not a claim about the record, so both directories are declared in ONE list
# (OUTPUT_DIRS) that the prune, the scope assertion and the count below all read.
#
# WHY DIGEST AND NOT A VERSION TAG
# -------------------------------
# A version tag is only immutable while its publisher is honest. A re-push under
# v1.0.48 changes the bytes that name means with no change to the file, and the only
# way to notice is to resolve the tag and compare — which is what step D does for
# the digest anyway. Pinning the digest and recording the version in a comment
# (the convention in objectstore/compose.yaml) gives both: bytes that cannot move, and a
# human-readable version that survives a re-pin.
#
# WHY THE DEFAULT, NOT THE TEXT — `${VAR:-…}` is reduced before comparing
# ----------------------------------------------------------------------
# Until 261116 this script compared the compose `image:` text to the lock key as an
# EXACT string. That was correct while both sides were literals, and it went blind
# the moment a pin moved behind an env indirection: since 261025 verisim-grocery
# reads
#   docker.io/smiti/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:341c…}
# while the lock records
#   docker.io/smiti/verisim-grocery@sha256:341c…
# (the registry prefix was itself an env indirection until it was retired 261219,
# t_18b938c5 — the reduction rule stays because the DIGEST is still interpolated on
# the compose side).
# Two different strings for one pin. The damage was worse than a failed comparison:
# the ref no longer contained a literal `@sha256:`, so it did not even classify as a
# digest pin — it was reported as "pinned to a VERSION tag" and skipped checks B, C,
# D-forward and E entirely. The ONE pin whose loss has already cost data dirs was the
# one pin the gate did not check. Nobody would have noticed a silent re-point.
#
# So both sides are reduced: every `${VAR:-default}` (or `${VAR-default}`) group
# becomes `default`, on the compose ref AND on the lock key, before anything is
# classified or compared. That is not a convenience, it is the right semantic — this
# checker runs offline against the TREE, and the default is exactly what a clone with
# no slot `.env` gets. What a particular slot actually runs is a different question,
# and it is asked of docker by --host (check F), never of the text.
#
# A group with NO default (`${VAR}`) cannot be reduced, so it is a hard failure, not a
# warning: a pin whose address depends on a slot's environment cannot be compared to
# the reviewed record, which is precisely the silent-blindness this gate exists to
# prevent. Give it a `:-` default — the repo's idiom for a value a slot must supply is
# `${MINIO_REGISTRY:-registry.invalid}`.
#
# WHY CHECK E EXPANDS THE HOST, AND ONLY THE HOST
# ----------------------------------------------
# Checks A–D ask questions about the TREE, so they use the default and nothing else.
# Check E asks a question about a REGISTRY, and the default is not an address: minio's
# registry is `${MINIO_REGISTRY:-registry.invalid}` and `registry.invalid` is a
# deliberate, by-design unresolvable sentinel (RFC 2606), because no public registry
# serves those digests. Until 261116 check E handed that sentinel to
# lib/registry-digest.sh as a hostname, got a transport failure back, and failed the
# run — so `--online`, the mode docs/image-pins.md prescribes for proving a pin on a
# slot, could NEVER exit 0 on a correct tree. A gate with a standing false failure is
# a gate people learn to skip; that is the same defect class as the reduction bug
# above, one check over.
#
# So check E alone resolves interpolation against the ENVIRONMENT (compose
# precedence: an exported variable wins, otherwise the default), and probes that host.
# Two limits, both deliberate:
#
#   * The DIGEST stays the tree's. Check E's question is "can a fresh slot re-fetch
#     the bytes this record claims?" — an env-supplied digest would answer a
#     different question (what one slot happens to run), which is check F's job. So
#     a re-pointed digest goes red under --online exactly as it does offline,
#     whatever the environment says.
#   * A host that is still `*.invalid` after expansion is NOT PROBED: it cannot
#     resolve by design, so a transport error there is not evidence about the image
#     and must not be reported as one. It is counted, named and printed on every run
#     (stderr, so --quiet cannot hide it) with the one thing that would change it
#     (supply the variable). Silence would be the other failure mode.
#
# Everything else — a real host that will not answer — is still a failed probe, and
# still a BAD: that is a broken slot, not a sentinel.
#
# USAGE
#   bash verify-image-pins.sh [--repo <path>] [--online] [--host <ssh-target>]
#                            [--json <outfile>] [--quiet]
#
#   --repo <path>   tree to check (default: parent of this script's directory)
#   --online         also resolve every pinned digest against its registry (network).
#                   Interpolated hosts are resolved from the environment; a host that
#                   is still a reserved `.invalid` sentinel is reported as not probed
#   --host <target> ssh target; verifies the RUNNING containers there match the pins
#   --json <file>    write the machine-readable result to <file>
#   --require-digest  also fail on version tags (postgres:18, superset:4.1.2), not
#                   just on floating ones. Off by default — see the two-tier note below.
#   --allow-unreachable  do not fail a pinned-but-registry-retired image (minio)
#   --quiet          only print failures and the final verdict
#
# Exit: 0 = every assertion passed, 1 = at least one failed, 2 = bad usage.

set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${HERE}/.."
ONLINE=0
HOST=""
SSH_KEY="${SSH_KEY:-}"     # -i <key> for --host; the slots are not on the default agent
JSON_OUT=""
QUIET=0
STRICT_LOCAL=1          # 1 = a pinned-but-unreachable image is a failure; see header
REQUIRE_DIGEST=0        # 1 = version tags fail too, not just floating ones

while [ $# -gt 0 ]; do
  case "$1" in
    --repo)   ROOT="$2"; shift 2 ;;
    --online) ONLINE=1; shift ;;
    --host)   HOST="$2"; shift 2 ;;
    --ssh-key) SSH_KEY="$2"; shift 2 ;;
    --json)   JSON_OUT="$2"; shift 2 ;;
    --quiet)  QUIET=1; shift ;;
    --require-digest) REQUIRE_DIGEST=1; shift ;;
    --strict-local) STRICT_LOCAL=1; shift ;;
    --allow-unreachable) STRICT_LOCAL=0; shift ;;
    -h|--help) awk 'NR>1{print} /^# Exit:/{exit}' "$0"; exit 0 ;;
    *) echo "verify-image-pins: unknown argument '$1'" >&2; exit 2 ;;
  esac
done
ROOT="$(cd "$ROOT" 2>/dev/null && pwd)" || { echo "verify-image-pins: bad --repo '$ROOT'" >&2; exit 2; }

FAILS=0
CHECKS=0
FAILED_LABELS=()
NOT_PROBED=0            # --online: pins whose registry host is a `.invalid` sentinel
NOT_PROBED_LINES=""     # one "<ref>  <reason>" line per such pin

say() { [ "$QUIET" = 1 ] || echo "$@"; }
ok()   { CHECKS=$((CHECKS+1)); say "  ok   $*"; }
bad()  { CHECKS=$((CHECKS+1)); FAILS=$((FAILS+1)); FAILED_LABELS+=("$*"); echo "  BAD  $*" >&2; }
note() { say "       $*"; }
# A note that --quiet must NOT swallow. "Some pins were not probed" is not a pass and
# not a failure, and hiding it under --quiet is how a skip becomes a silent pass.
note_always() { echo "$@" >&2; }

# --- reduce an interpolated ref to what a fresh clone would pull --------------
# normalise_ref <ref> -> <ref with every ${VAR:-default} / ${VAR-default} replaced
# by `default`. Nested groups are reduced one level per pass (bounded, because a
# pathological ref should not hang the gate). A group with NO default survives —
# the caller detects the leftover `$` and fails it, since such a pin is not
# comparable to anything. See "WHY THE DEFAULT, NOT THE TEXT" in the header.
normalise_ref() {
  local s="$1" prev="" i=0
  while [ "$s" != "$prev" ] && [ "$i" -lt 8 ]; do
    prev="$s"
    s="$(printf '%s' "$s" | sed -E 's/\$\{[A-Za-z_][A-Za-z0-9_]*:?-([^}]*)\}/\1/g')"
    i=$((i+1))
  done
  printf '%s' "$s"
}

# --- expand an interpolated ref against the ENVIRONMENT (check E only) --------
# expand_ref <text> -> <text with every ${VAR} / ${VAR:-default} / ${VAR-default}
# resolved against the exported environment, falling back to the default exactly as
# compose does: `:-` and `-` mean the same thing here because an exported-but-empty
# registry host is no more an address than an unset one.
#
# Used ONLY to find the HOST check E probes. Checks A–D must not call this: they ask
# about the tree, and using the environment there would make a verdict depend on whose
# shell ran it. See "WHY CHECK E EXPANDS THE HOST, AND ONLY THE HOST" in the header.
#
# The parsing is the same shape as verify-registry-recovery.sh's expand_ref (which
# needed it for the same reason, 261004): walk `${…}` groups, no eval, no nesting
# beyond a bounded number of passes, and anything this cannot parse is left alone in
# the string — where the `.invalid` sentinel test or a failed probe still sees it.
# `eval` is not used deliberately: the text comes from a compose file, and a gate that
# executes what it is checking is a gate that can be turned into a shell.
expand_ref() {
  local s="$1" out rest body name dflt guard=0
  while [[ "$s" == *'${'* ]] && [ "$guard" -lt 8 ]; do
    guard=$((guard+1)); out=""; rest="$s"
    while [[ "$rest" == *'${'* ]]; do
      out+="${rest%%\$\{*}"
      body="${rest#*\$\{}"; body="${body%%\}*}"
      case "$body" in
        *:-*) name="${body%%:-*}"; dflt="${body#*:-}"
              [ -n "${!name:-}" ] && out+="${!name}" || out+="$dflt" ;;
        *-*)  name="${body%%-*}"; dflt="${body#*-}"
              if [ -n "${!name+set}" ]; then out+="${!name}"; else out+="$dflt"; fi ;;
        *)    if [ -n "${!body+set}" ]; then out+="${!body}"; else out+='${'"$body"'}'; fi ;;
      esac
      rest="${rest#*\}}"
    done
    s="${out}${rest}"
  done
  printf '%s' "$s"
}

# is_sentinel_host <repo-or-host> -> 0 when the registry HOST is a reserved `.invalid`
# name. RFC 2606 reserves that TLD so it can never resolve, which is exactly why the
# repo uses it as the "no registry configured on this slot" placeholder: a transport
# error for such a host is created by the placeholder, not by the image, so check E
# must report it as NOT PROBED rather than as a failed probe about the pin.
is_sentinel_host() {
  local host="${1%%/*}"
  case "$host" in
    *.invalid|*.invalid:*) return 0 ;;
    *) return 1 ;;
  esac
}

# --- collect the image: lines -------------------------------------------------
# Every `image:` line in every compose file under the tree. A stack may declare
# more than one (superset does, three times), so this is a list, not a single value.
# grep -n prefixes each hit with its real line number; keep that rather than
# counting, so a failure points at the line an operator will actually open.
# Format collected: <file>|<line-no>|<ref as written>|<ref reduced to defaults>
# Both forms are kept: the raw one is what the operator must see in a message (it
# is the text in their file), the reduced one is what every check compares.
COLLECT="$(mktemp)"; trap 'rm -f "$COLLECT"' EXIT
# The file set is the RECORD, not test output: the output directories are pruned
# here (see "WHY TEST OUTPUT IS NOT SCANNED") and the SAME OUTPUT_DIRS list feeds
# every check below, so no check can drift back to walking output. -type f so a
# directory named compose.yaml cannot be handed to grep as a file.
#
# `_backups` joined the list with `logs` (t_d4393d2d): a credential rotation copies
# whole stacks aside ON THE SLOT (`_backups/cred-rotation-<tag>/compose.yaml`) —
# untracked output that a bare checkout cannot even see. It was not a red here,
# because the coverage assertion below is subset-based, but the backup was still
# scanned and reported as a stack ("12 compose file(s) scanned, 9 stack
# directories", then a warn on the backup's floating redis tag). Output is not a
# claim about the record, so it is pruned on the same one list.
OUTPUT_DIRS=(logs _backups)
_output_re() {  # _output_re -> logs|_backups, for grep -E
  local re
  re="$(printf '%s|' "${OUTPUT_DIRS[@]}")"
  printf '%s\n' "${re%|}"
}
compose_files() {  # compose_files <root> -> every compose file on the record, output pruned
  local root="$1" d prune=()
  for d in "${OUTPUT_DIRS[@]}"; do prune+=(-not -path "*/$d/*"); done
  find "$root" \( -name 'compose.yaml' -o -name 'docker-compose*.yml' \
                   -o -name 'docker-compose*.yaml' \) -type f \
                 -not -path '*/.git/*' "${prune[@]}" 2>/dev/null | sort
}
pruned_files() {  # pruned_files <root> -> compose files on disk that compose_files dropped
  local root="$1" f listed
  listed="$(compose_files "$root")"
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    grep -qxF "$f" <<< "$listed" || printf '%s\n' "$f"
  done < <(find "$root" \( -name 'compose.yaml' -o -name 'docker-compose*.yml' \
                -o -name 'docker-compose*.yaml' \) -type f -not -path '*/.git/*' 2>/dev/null | sort)
}
COMPOSE_FILES="$(compose_files "$ROOT")"
while IFS= read -r f; do
  [ -n "$f" ] || continue
  while IFS= read -r hit; do
    ln="${hit%%:*}"
    raw="${hit#*:}"
    ref="$(printf '%s' "$raw" \
      | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
    [ -n "$ref" ] || continue
    printf '%s|%s|%s|%s\n' "$f" "$ln" "$ref" "$(normalise_ref "$ref")" >> "$COLLECT"
  done < <(grep -nE '^[[:space:]]*image:' "$f" 2>/dev/null)
done <<< "$COMPOSE_FILES"

TOTAL="$(wc -l < "$COLLECT" | tr -d ' ')"
say "=== image pin verification"
say "tree:  $ROOT"
say "image: lines found: $TOTAL"
say ""

[ "$TOTAL" -gt 0 ] || { bad "found no image: lines under $ROOT (wrong tree?)"; }

# --- the scope is ASSERTED, not assumed --------------------------------------
# The prune above is the whole fix, so a prune that quietly swallowed a real stack
# would make every check below prove less than it claims while still printing PASS.
# The cheap tripwire is the top-level stack directories: every stack in this repo is
# `*/compose.yaml`, test output is never one, and the fixture variants look like real
# stacks by design — so counting them is the only thing that tells a correct prune
# from an over-broad one.
STACK_DIRS="$(cd "$ROOT" && ls -d */compose.yaml 2>/dev/null | sort)"
STACK_DIR_COUNT="$(printf '%s\n' "$STACK_DIRS" | grep -c . || true)"
FOUND_FILES="$(printf '%s\n' "$COMPOSE_FILES" | grep -c . || true)"
MISSING_STACKS=""
while IFS= read -r rel; do
  [ -n "$rel" ] || continue
  grep -qxF "$ROOT/$rel" <<< "$COMPOSE_FILES" || MISSING_STACKS="${MISSING_STACKS} ${rel}"
done <<< "$STACK_DIRS"
# Say how much output the prune took, split by directory: the count is what answers
# "why is this 12 and not 9" without a second find, and an output directory that
# silently stopped matching still shows up as a 0.
PRUNED_FILES="$(pruned_files "$ROOT")"
PRUNED_COUNT="$(printf '%s\n' "$PRUNED_FILES" | grep -c . || true)"
PRUNED_DETAIL=""
for _d in "${OUTPUT_DIRS[@]}"; do
  _n="$(printf '%s\n' "$PRUNED_FILES" | grep -cE "(^|/)$_d/" || true)"
  PRUNED_DETAIL="${PRUNED_DETAIL}${PRUNED_DETAIL:+, }${_n:-0} under $_d"
done
unset _d _n
say "  excluded as output, not a stack: ${PRUNED_COUNT:-0} compose file(s) (${PRUNED_DETAIL})"
if [ "${STACK_DIR_COUNT:-0}" = 0 ]; then
  bad "no top-level */compose.yaml stack directories under $ROOT — cannot prove the scan covers the tree"
elif [ -n "$MISSING_STACKS" ]; then
  bad "stack scan swallowed stack(s) on disk:${MISSING_STACKS} — the output-dir prune is too wide"
else
  ok "stack scan covers every stack on disk ($FOUND_FILES compose file(s) scanned, $STACK_DIR_COUNT stack directories; output pruned: ${OUTPUT_DIRS[*]})"
fi
OUTPUT_RE="$(_output_re)"
OUTPUT_HITS="$(printf '%s\n' "$COMPOSE_FILES" | grep -cE "(^|/)(${OUTPUT_RE})/" || true)"
if [ "${OUTPUT_HITS:-0}" = 0 ]; then
  ok "stack scan reads the record only (no compose file under ${OUTPUT_DIRS[*]})"
else
  bad "stack scan still reads output: $OUTPUT_HITS compose file(s) under ${OUTPUT_DIRS[*]}"
fi

FLOATING_RE='^[^[:space:]]+:(latest|stable|main|master|edge|dev|nightly|rolling)$'

# --- A + B: every image line is a digest pin ---------------------------------
# TWO TIERS, because "not a digest" and "not a version" are not the same defect.
#
#   FLOATING  :latest/:stable/:main/…  -> always a FAILURE. This is H6. The tag can
#                                      move with no edit and no diff, which is the
#                                      "a rebuild is a redeploy" failure.
#   VERSION   postgres:18, superset:4.1.2  -> a WARN by default, a FAILURE under
#                                      --require-digest. A version tag is a real
#                                      pin: it names a release, and both slots
#                                      resolve it identically. It is not free
#                                      either — a publisher can re-push under it —
#                                      but that is a different, slower class than
#                                      `:latest`, and calling it a failure here
#                                      would drown the signal this card exists to
#                                      carry. The list is printed every run so the
#                                      remaining work is visible, not hidden.
WARN_COUNT=0
WARNED=""
PINNED_LIST="$(mktemp)"; SLOT_LIST="$(mktemp)"
trap 'rm -f "$COLLECT" "$PINNED_LIST" "$SLOT_LIST"' EXIT
while IFS='|' read -r f ln ref nref; do
  rel="${f#$ROOT/}"
  # An interpolation with no default cannot be reduced, so nothing below can
  # compare this pin to the reviewed record. That is not a warning: a pin the gate
  # cannot see is the failure mode this whole file exists to prevent.
  if printf '%s' "$nref" | grep -q '\$'; then
    bad "$rel:$ln image ref is not checkable — interpolation with no default ($ref)"
    note 'A pin whose address depends on a slot'"'"'s environment cannot be compared to'
    note 'docs/image-pins.lock, so a re-point of its digest would pass unexamined.'
    note 'Give the group a default: ${VAR:-<default>} — for a value every slot must'
    note 'supply, the repo idiom is ${MINIO_REGISTRY:-registry.invalid}.'
    continue
  fi
  case "$nref" in
    *@sha256:*)
      dig="${nref#*@}"
      hex="${dig#sha256:}"
      if [ "${#hex}" = 64 ] && [ "$(printf '%s' "$hex" | tr -cd '0-9a-f' | wc -c | tr -d ' ')" = 64 ]; then
        ok "$rel:$ln pinned by digest — ${hex:0:12}…"
        # Field 5 is the repo check E will probe: the raw ref's repo part expanded
        # against the environment (see "WHY CHECK E EXPANDS THE HOST"). It is computed
        # here, once, so every consumer sees the same host — and so the digest in
        # field 4 stays the TREE's, never the environment's.
        #
        # Field 6 is the env var name when the DIGEST ITSELF is an interpolation
        # (`repo@${VAR:-sha256:…}`); empty for a literal digest ref. Check G (--host)
        # asks the slot's stack `.env` for this variable. Derived from the RAW ref,
        # because `nref` has already had the group reduced to its default.
        dig_var=""
        case "${ref#*@}" in
          '${'*'}'*)
            dig_var="$(printf '%s' "${ref#*@}" \
              | sed -nE 's/^\$\{([A-Za-z_][A-Za-z0-9_]*)(:-|-).*/\1/p')"
            ;;
        esac
        printf '%s|%s|%s|%s|%s|%s\n' "$(dirname "$rel")" "$ln" "$nref" "$dig" \
          "$(expand_ref "${ref%%@*}")" "$dig_var" >> "$PINNED_LIST"
      else
        bad "$rel:$ln digest is not 64 hex chars: $ref"
      fi
      ;;
    *:*)
      if printf '%s' "$ref" | grep -qE "$FLOATING_RE"; then
        bad "$rel:$ln pins a FLOATING TAG ($ref) — a tag is not a version"
        note "This is finding H6. It already bit us: fnsys/dockhand:latest resolved to"
        note "v1.0.50 on 2026-09-30 while both slots ran v1.0.48 under the same tag."
        note "Fix: pin repo@sha256:… and record the version in a comment."
      elif [ "$REQUIRE_DIGEST" = 1 ]; then
        bad "$rel:$ln is a bare tag, not a digest ($ref) — --require-digest is on"
        note "A version tag can be re-pushed under. Pin repo@sha256:… and record the"
        note "version in a comment, then re-run to confirm the digest still resolves."
      else
        WARN_COUNT=$((WARN_COUNT+1))
        WARNED="${WARNED}${rel}:$ln ($ref)
"
        say "  warn $rel:$ln pinned to a VERSION tag, not a digest ($ref)"
      fi
      ;;
    *)
      bad "$rel:$ln has no tag or digest ($ref) — compose would assume :latest"
      ;;
  esac
done < "$COLLECT"

if [ "$WARN_COUNT" -gt 0 ]; then
  say ""
  say "  $WARN_COUNT image(s) on a version tag (not H6, but re-pushable — see docs/image-pins.md):"
  printf '%s' "$WARNED" | sed 's/^/    /'
  say "    promote these to failures with: verify-image-pins.sh --require-digest"
fi

# --- C: pull_policy: missing on every digest-pinned stack -------------------
# Without it, `compose up` on a host that already holds the bytes can still go
# looking for a manifest. That is harmless for a re-resolvable pin and fatal for
# a locally-only one, so it is required for all of them.
say ""
say "  pull_policy on pinned stacks:"
while IFS='|' read -r stackdir ln ref dig probed_repo dig_var; do
  rel="$stackdir/compose.yaml"
  stack="$(basename "$stackdir")"
  if grep -qE '^[[:space:]]*pull_policy:[[:space:]]*missing[[:space:]]*$' "$ROOT/$rel" 2>/dev/null; then
    ok "$stack sets pull_policy: missing"
  else
    bad "$stack pins by digest but does NOT set pull_policy: missing"
    note "compose up may chase a manifest; for a locally-only pin (minio) that is a hard failure."
  fi
done < "$PINNED_LIST"

# --- D: does the record match the REVIEWED digest? --------------------------
# The check that makes the pin mean something. Verified necessary on 2026-10-01:
# re-pointing dockhand to a different valid digest passed every other check, so
# without this the checker says PASS to an unaudited redeploy.
# See the header and docs/image-pins.lock for why the reviewed set lives in its
# own committed file.
LOCK="$ROOT/docs/image-pins.lock"
say ""
if [ ! -f "$LOCK" ]; then
  bad "docs/image-pins.lock is missing — there is no record of which digests were reviewed"
  note "A digest pin with no reviewed-digest record is unverifiable by construction."
  note "Create it (see its header) or run with --allow-missing-lock to skip this check."
else
  ok "docs/image-pins.lock present"
  # lock keys: repo@sha256:… (tag-less, digest-full), one per line, '#' comments.
  # Each key is reduced the same way a compose ref is (see "WHY THE DEFAULT, NOT THE
  # TEXT" in the header), so the record may carry `${VAR:-default}` exactly as the
  # compose file writes it — and a literal key still matches an interpolated ref.
  #
  # SLOT-LOCAL PINS are a second line shape, marked in the comment:
  #   <repo>@<sha256:…>\t# [slot-local host=<ssh-target> container=<name>] <note>
  # It records a container a slot runs that the deploy tree does NOT own — the
  # documented allowance (docs/image-pins.md, "Slot-local pins") for a stack that
  # cannot live in the tree: start.sh starts every tree stack on BOTH slots, and
  # prod/109 must not run a test-only agent (the Dockhand edge agent on test/107).
  # A slot-local line is a reviewed digest like any other, but there is no tree
  # compose file to compare it against:
  #   * it is excluded from the tree-pin comparison BOTH ways — a tree `image:`
  #     line still needs a normal record line, and the reverse arm ("lock entry
  #     nothing pins") judges tree keys only, so a slot-local line is not stale;
  #   * it is asserted on its own (a 64-hex digest, a host=, a container=);
  #   * --online probes its digest, and --host reads the container back off the slot
  #     the line NAMES — a line for another slot is a note, never a failure.
  LOCK_KEYS=""
  while IFS= read -r _raw; do
    [ -n "$_raw" ] || continue
    _key="$(printf '%s' "$_raw" | sed -E 's/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
    case "$_key" in *@sha256:*) ;; *) continue ;; esac
    _comment="$(printf '%s' "$_raw" | sed -nE 's/^[^#]*#[[:space:]]*(.*)$/\1/p')"
    case "$_comment" in
      '[slot-local '*)
        _meta="${_comment#'[slot-local '}"; _meta="${_meta%%]*}"
        _host=""; _container=""
        for _tok in $_meta; do
          case "$_tok" in
            host=*) _host="${_tok#host=}" ;;
            container=*) _container="${_tok#container=}" ;;
          esac
        done
        _repo="${_key%@sha256:*}"; _dig="${_key##*@}"; _hex="${_dig#sha256:}"
        if [ -z "$_host" ] || [ -z "$_container" ]; then
          bad "slot-local lock entry $_repo is missing host= or container= in its [slot-local …] marker"
          note "The marker is [slot-local host=<ssh-target> container=<name>] — the checker"
          note "needs both to read the pin back off the slot that runs it."
          continue
        fi
        if [ "${#_hex}" != 64 ] || [ "$(printf '%s' "$_hex" | tr -cd '0-9a-f' | wc -c | tr -d ' ')" != 64 ]; then
          bad "slot-local lock entry $_repo digest is not 64 hex chars: $_dig"
          continue
        fi
        if printf '%s' "$_key" | grep -q '\$'; then
          bad "slot-local lock entry is not checkable — interpolation with no default ($_key)"
          continue
        fi
        printf '%s|%s|%s|%s|%s\n' "$_host" "$_container" "$_key" "$_dig" "$_repo" >> "$SLOT_LIST"
        ok "slot-local pin $_repo@${_dig:7:12}… recorded (host=$_host, container=$_container)"
        ;;
      *)
        LOCK_KEYS="${LOCK_KEYS}${_key}"$'\n'
        ;;
    esac
  done < "$LOCK"
  LOCK_KEYS="${LOCK_KEYS%$'\n'}"
  LOCK_NORM=""
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    LOCK_NORM="${LOCK_NORM}$(normalise_ref "$k")"$'\n'
  done <<< "$LOCK_KEYS"
  LOCK_KEYS="${LOCK_NORM%$'\n'}"
  # A key that could not be reduced can never be matched, so say THAT rather than
  # letting the reverse direction call it a stale entry with a misleading reason.
  while IFS= read -r k; do
    case "$k" in
      *'$'*)
        bad "docs/image-pins.lock entry is not checkable — interpolation with no default ($k)"
        note "The record must name what a fresh clone pulls; give the group a default"
        note '(${VAR:-<default>}) or write the resolved value literally.'
        ;;
    esac
  done <<< "$LOCK_KEYS"
  while IFS='|' read -r stackdir ln ref dig probed_repo dig_var; do
    repo="${ref%@sha256:*}"
    key="$repo@$dig"
    if grep -Fxq "$key" <<< "$LOCK_KEYS"; then
      ok "$stackdir/compose.yaml:$ln digest matches the reviewed record (${dig:7:12}…)"
    elif grep -Fq "$repo@" <<< "$LOCK_KEYS"; then
      bad "$stackdir/compose.yaml:$ln digest does NOT match the reviewed record"
      note "  compose file: $dig"
      note "  reviewed:     $(printf '%s\n' "$LOCK_KEYS" | grep -F "$repo@" | head -1 | sed 's/.*@//')"
      note "This is a silent unaudited redeploy unless it is a deliberate bump. Either"
      note "revert the compose file, or bump BOTH files in one commit and say why — see"
      note "the update path at the top of docs/image-pins.lock."
    else
      bad "$stackdir/compose.yaml:$ln pins a digest that is not in docs/image-pins.lock at all ($repo)"
      note "A new image was added without recording the reviewed digest. Add a line to"
      note "docs/image-pins.lock (with the version and a CVE-scan result) in the same commit."
    fi
  done < "$PINNED_LIST"
  # The reverse direction: a lock entry nothing pins is a stale record. Checked
  # against PINNED_LIST field 3 (the full image ref), which is the only place a
  # pinned ref is recorded in a form comparable to a lock key.
  #
  # The comparison is a FIXED-STRING one, not a regexp. It used to build an awk
  # pattern out of the repo path (`$3 ~ "^" r "@"`), which breaks on any image ref
  # containing a regexp metacharacter — and an `image:` line may legitimately carry
  # one, because compose interpolation puts `${VAR:-default}` at the front of the
  # registry host. Every such ref reported "the lock records X but no compose file
  # pins it", i.e. this check called a perfectly consistent tree divergent.
  #
  # index() instead: substring, no metacharacter interpretation, and `$3` is still
  # anchored by the surrounding `==` on the whole field. A prefix match on
  # `krepo@` would be too loose (a lock key of `admin/mc@…` would match a pinned
  # `admin/mc2@…`), so the `@` that separates repo from digest is part of the
  # needle and the match must start at position 1.
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    krepo="${k%@sha256:*}"
    if ! awk -F'|' -v r="$krepo" \
         'index($3, r "@") == 1 {found=1} END{exit !found}' "$PINNED_LIST"; then
      bad "docs/image-pins.lock records $krepo but no compose file pins it"
      note "The reviewed record and the tree have diverged — one of them was edited"
      note "without the other. Stale lock entries make the whole file untrustworthy."
    fi
  done <<< "$LOCK_KEYS"
fi

# --- E: does every pinned digest still resolve? -----------------------------
# This is the step a grep cannot do, and the reason "pinned" is not the same as
# "verified". Registry-backed digests must return a manifest; a digest that no
# longer resolves is a pin that cannot be honoured by a fresh slot.
REG_STATE="$(mktemp)"; trap 'rm -f "$COLLECT" "$PINNED_LIST" "$SLOT_LIST" "$REG_STATE"' EXIT
if [ "$ONLINE" = 1 ]; then
  say ""
  say "  registry re-resolvability (--online):"
  while IFS='|' read -r stackdir ln ref dig probed_repo dig_var; do
    repo="${ref%%@sha256:*}"
    # NOT PROBED: the host is still a reserved `.invalid` name after expansion, i.e.
    # no slot has told this run where the registry is. Such a host cannot resolve by
    # design, so probing it produces a transport error that is evidence about the
    # placeholder and nothing about the image. Counting it as a failure is what made
    # `--online` unable to pass on a correct tree (t_606fd550); counting it as a pass
    # would be a silent skip. It is named, counted and printed unconditionally.
    if is_sentinel_host "$probed_repo"; then
      NOT_PROBED=$((NOT_PROBED+1))
      NOT_PROBED_LINES="${NOT_PROBED_LINES}  ${probed_repo}@${dig:7:12}…  (host is the committed placeholder)\n"
      printf 'not-probed|%s|%s\n' "$probed_repo" "$dig" >> "$REG_STATE"
      continue
    fi
    # Say which host was actually asked when it did not come from the ref's default:
    # a reader must never have to guess whether `registry.invalid` or the slot's real
    # registry was probed.
    if [ "$probed_repo" != "$repo" ]; then
      note "probing $repo at the host the environment supplies — $probed_repo"
    fi
    if out="$(bash "$HERE/lib/registry-digest.sh" "$probed_repo" "$dig" 2>&1)"; then
      ok "$probed_repo@${dig:7:12}… still resolves in its registry"
      printf 'ok|%s|%s\n' "$probed_repo" "$dig" >> "$REG_STATE"
    else
      case "$out" in
        *http-429*)
          # Docker Hub's unauthenticated pull limit (100 per 3600 s per IP). Measured
          # 2026-12-29 08:46 EST, prod/109: five Hub-hosted pins were reported "does NOT
          # resolve in any registry" while the registry was actually answering
          #   HTTP/2 429   x-ratelimit-remaining: 0;w=3600
          #   {"errors":[{"code":"TOOMANYREQUESTS","message":"You have reached your
          #     unauthenticated pull rate limit."}]}
          # The PROBE was refused, not the digest: the identical tree PASSED (61/61) on
          # test/107 minutes earlier, which had spent the quota first. That is an
          # availability fact about this runner's IP. Report it as NOT PROBED — named and
          # counted, never silent — and never as a missing digest; a retry or an
          # authenticated probe answers it.
          NOT_PROBED=$((NOT_PROBED+1))
          NOT_PROBED_LINES="${NOT_PROBED_LINES}  ${probed_repo}@${dig:7:12}…  (registry rate-limited: HTTP 429)\n"
          note_always "not probed $probed_repo@${dig:7:12}… : registry rate-limited (HTTP 429 — Docker Hub unauthenticated pull limit; retry or authenticate; NOT a verdict on the pin)"
          printf 'not-probed|%s|%s\n' "$probed_repo" "$dig" >> "$REG_STATE"
          ;;
        *UNREACHABLE*)
          # The registry cannot serve these bytes. Two quite different causes, and
          # the message must not conflate them:
          #   * RETIRED   the publisher deleted the image (minio: quay 401s the whole
          #               namespace, Docker Hub 404s). No tag would help either.
          #   * ORPHANED  the repo is alive and publishing, but THIS digest is under
          #               no tag — a pin that survived a re-push or a force-push that
          #               dropped it (smiti/verisim-grocery, verified 261001: the repo
          #               has 18 tags and a live `latest`, and none of them is this
          #               digest).
          # Both mean "a fresh slot cannot rebuild this stack", which is the fact
          # that matters; the distinction decides who fixes it. The compose file's
          # own comment says which one this is — look there before re-pinning.
          if [ "$STRICT_LOCAL" = 1 ]; then
            bad "$probed_repo@${dig:7:12}… does NOT resolve in any registry"
            note "  registry said: $(printf '%s' "$out" | sed -E 's/^(UNREACHABLE|ERROR) [0-9a-z-]+ //')"
            note "A fresh slot CANNOT rebuild this stack — there is nothing to pull. The pin"
            note "itself is still correct and locally verifiable; the bytes just live only where"
            note "they already are. Cause is RETIRED (image withdrawn) or ORPHANED (digest under"
            note "no tag) — the stack's compose.yaml comment says which. Remedies: vendor the"
            note "bytes (t_03f13a8f), or re-pin to a digest the registry does serve."
            printf 'unreachable|%s|%s\n' "$repo" "$dig" >> "$REG_STATE"
          else
            note "warn $probed_repo@${dig:7:12}… does not resolve (allowed by --allow-unreachable)"
            printf 'unreachable|%s|%s\n' "$probed_repo" "$dig" >> "$REG_STATE"
          fi
          ;;
        *)
          bad "$probed_repo@${dig:7:12}… registry check failed: $(printf '%s' "$out" | tr '\n' ' ')"
          note "A failed PROBE is not evidence about the image. Re-run before acting on it."
          note "The probe went to $probed_repo — a transport failure here is a fact about that"
          note "host (DNS/TLS/credential), not a verdict on the pin."
          printf 'error|%s|%s\n' "$probed_repo" "$dig" >> "$REG_STATE"
          ;;
      esac
    fi
  done < "$PINNED_LIST"
  # Slot-local pins are probed the same way: the repo is named literally in the
  # record, so no environment expansion is needed (and none is allowed — the key
  # may not carry an interpolation, see check D).
  while IFS='|' read -r _shost _sctr _skey _sdig _srepo; do
    [ -n "${_srepo:-}" ] || continue
    if out="$(bash "$HERE/lib/registry-digest.sh" "$_srepo" "$_sdig" 2>&1)"; then
      ok "slot-local $_srepo@${_sdig:7:12}… still resolves in its registry"
      printf 'ok|%s|%s\n' "$_srepo" "$_sdig" >> "$REG_STATE"
    elif [[ "$out" == *http-429* ]]; then
      # Same rate-limit case as the tree pins above: the probe was refused, not the digest.
      NOT_PROBED=$((NOT_PROBED+1))
      NOT_PROBED_LINES="${NOT_PROBED_LINES}  $_srepo@${_sdig:7:12}…  (registry rate-limited: HTTP 429)\n"
      note_always "not probed slot-local $_srepo@${_sdig:7:12}… : registry rate-limited (HTTP 429 — retry or authenticate; NOT a verdict on the pin)"
      printf 'not-probed|%s|%s\n' "$_srepo" "$_sdig" >> "$REG_STATE"
    else
      bad "slot-local $_srepo@${_sdig:7:12}… does NOT resolve in any registry"
      note "  registry said: $(printf '%s' "$out" | sed -E 's/^(UNREACHABLE|ERROR) [0-9a-z-]+ //')"
      note "A fresh slot CANNOT rebuild the container that runs it (host=$_shost). Re-pin to"
      note "a digest the registry serves, or record the retirement on the card that owns it."
      printf 'unreachable|%s|%s\n' "$_srepo" "$_sdig" >> "$REG_STATE"
    fi
  done < "$SLOT_LIST"
  # The third outcome, kept separate from pass and fail on purpose. It must never be
  # silent (a skip nobody sees is a gate that stopped checking) and it must never be a
  # failure (a placeholder is not the image's fault). Printed on stderr so --quiet
  # cannot hide it, and counted in the JSON as "not_probed".
  if [ "$NOT_PROBED" -gt 0 ]; then
    note_always ""
    note_always "  NOTE: $NOT_PROBED pin(s) NOT PROBED — registry host supplied per slot, or registry rate-limited (HTTP 429):"
    note_always "$(printf '%b' "$NOT_PROBED_LINES")"
    note_always "        That host is the committed sentinel (a reserved .invalid name), so it"
    note_always "        cannot resolve anywhere. Nothing was checked about these images in this"
    note_always "        run, and nothing was failed about them either. To probe them, supply the"
    note_always "        variable the ref interpolates, e.g.:"
    note_always "          MINIO_REGISTRY=<registry-host> bash $0 --online"
    note_always "        (on a slot: set -a; . ./global.env; set +a, then the same command)"
  fi
else
  say ""
  note "skipping registry re-resolvability (pass --online to include it;"
  note " it is the check that makes a pin verified rather than merely written)"
fi

# --- E: does the RUNNING host match the pin? --------------------------------
# Read back from docker, never inferred from the compose file: the finding this
# whole card exists for is a compose file that disagrees with what runs.

# service_container_for <compose-file> <image-line-no> <digest> -> container_name
#
# A stack may pin SEVERAL images (minio pins the server AND mc), so the container
# must be resolved from the SERVICE BLOCK that owns the image, not from the first
# container_name: in the file. Taking the first one made `mc` get checked against
# the `minio` container and report a mismatch that was pure fiction.
#
# The reliable key is the enclosing service name: a line indented by exactly two
# spaces whose value is empty starts a new service block (`  minio:`,
# `  minio-init:`). Everything indented more belongs to that service, including
# both its `container_name:` and its `image:` — and in this repo container_name
# comes BEFORE image, so tracking the block (not the last-seen container_name)
# is what makes both orders work.
service_container_for() { # <file> <image-line-no>
  local f="$1" want_line="$2"
  [ -f "$f" ] || { echo ""; return; }
  awk -v wl="$want_line" '
    {
      raw = $0
      line = raw
      sub(/[[:space:]]*#.*$/, "", line)          # drop trailing comments
      if (line ~ /^  [A-Za-z0-9_.-]+:[[:space:]]*$/) {   # exactly 2 spaces, empty value
        svc = line
        sub(/^  /, "", svc)
        sub(/:[[:space:]]*$/, "", svc)
        cname = ""
      }
      if (line ~ /^[[:space:]]+container_name:/) {
        v = line
        sub(/^[[:space:]]*container_name:[[:space:]]*/, "", v)
        gsub(/[[:space:]]/, "", v)
        cname = v
      }
      if (NR == wl) {
        # an explicit container_name wins; otherwise compose derives it from the
        # service key, which is exactly what docker will be using
        print (cname != "" ? cname : svc)
        exit
      }
    }' "$f"
}
if [ -n "$HOST" ]; then
  say ""
  say "  running containers on $HOST (read back from docker, not from the record):"
  SSH_OPTS=(-o ConnectTimeout=12 -o BatchMode=yes)
  [ -n "$SSH_KEY" ] && SSH_OPTS+=(-i "$SSH_KEY")
  # ssh reads stdin, and this loop is fed by a pipe (a here-string). Without
  # -n, ssh swallows the remainder of PINNED_LIST and the loop silently checks
  # exactly ONE image and reports success — a check that verifies 1 of 5 and looks
  # like it verified all of them. -n redirects ssh's stdin from /dev/null.
  run_on_host() { ssh -n "${SSH_OPTS[@]}" "$HOST" "$@" 2>&1; }
  if ! grep -qE '^[0-9]' < <(run_on_host 'docker version --format "{{.Server.Version}}"'); then
    bad "cannot query docker on $HOST (ssh or docker permission failure)"
  else
    # One stack can pin SEVERAL images (minio pins both the server and mc). The
    # earlier version took the first `container_name:` in the file for every pinned
    # image, so `mc` was checked against the `minio` container and reported a
    # fabricated mismatch. Pair each image with the SERVICE it belongs to instead:
    # the image: line and the container_name: of the same service block.
    while IFS='|' read -r stackdir rel ref dig probed_repo dig_var; do
      stack="$(basename "$stackdir")"
      cfile="$ROOT/$stackdir/compose.yaml"
      cname="$(service_container_for "$cfile" "$rel")"
      [ -n "$cname" ] || cname="$stack"
      got="$(run_on_host "docker inspect --format '{{.Image}}' $cname" | head -1)"
      if [ -z "$got" ]; then
        bad "$stack: container '$cname' is not running on $HOST (pin cannot be confirmed)"
      elif [ "$got" = "$dig" ]; then
        ok "$stack runs the pinned digest exactly (${got:7:19}…)"
      else
        bad "$stack RUNS DIFFERENT BYTES than the pin"
        note "  record says: $dig"
        note "  $cname runs:  $got"
        note "The record and the slot have diverged. Work out which one is wrong before"
        note "trusting either — this is the H6 failure mode (a rebuild moved the image)."
      fi
    done <<< "$(cat "$PINNED_LIST")"
    # Slot-local pins: read back only on the slot the record line names. A line
    # for another slot is a note — the prod/109 run must not fail over a container
    # that deliberately does not exist there.
    while IFS='|' read -r _shost _sctr _skey _sdig _srepo; do
      [ -n "${_srepo:-}" ] || continue
      if [ "$_shost" != "$HOST" ]; then
        note "slot-local $_srepo@${_sdig:7:12}… is recorded for $_shost (container $_sctr) — not checked on $HOST"
        continue
      fi
      got="$(run_on_host "docker inspect --format '{{.Image}}' $_sctr" | head -1)"
      if [ -z "$got" ]; then
        bad "slot-local $_srepo: container '$_sctr' is not running on $HOST (pin cannot be confirmed)"
      elif [ "$got" = "$_sdig" ]; then
        ok "slot-local $_srepo runs the pinned digest exactly on $HOST ($_sctr, ${got:7:19}…)"
      else
        bad "slot-local $_srepo RUNS DIFFERENT BYTES than the pin"
        note "  record says: $_sdig"
        note "  $_sctr runs:  $got"
        note "The record and the slot have diverged — re-pin BOTH the record and the slot's"
        note "compose stack, or roll the container back, before trusting either."
      fi
    done < "$SLOT_LIST"

    # --- G: does the slot still carry its site-local .env pin? ----------------
    # WHY CHECK G EXISTS
    # ------------------
    # `verisim-grocery`'s digest lives behind an interpolation:
    #   image: docker.io/smiti/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:…}
    # Every TREE check reduces that group to its default — which is the reviewed
    # pin only because a re-pin edits compose.yaml AND docs/image-pins.lock in one
    # commit (check D). A SLOT is supposed to override the default from its
    # gitignored `.env` so a tracked fallback bump cannot move it (t_66647bbd).
    # When a re-provision wipes `.env`, compose falls back to the default, which
    # today EQUALS the tree pin — so check F (running == tree pin) reads PASS even
    # though the site-local pin is gone. The next fallback bump would then move the
    # slot with no alarm: precisely the failure the pin exists to prevent.
    # Measured 2026-12-29 on prod/109: during the unpinned window `--online --host`
    # printed PASS (60 assertions). So --host also asks the slot for the variable
    # the ref interpolates:
    #   * no active value (missing .env, commented line, or empty — `:-` treats
    #     empty as unset, so compose uses the default) -> BAD "no .env pin";
    #   * a value that is not sha256:<64 hex> -> BAD (compose cannot resolve it);
    #   * a valid value that differs from the reviewed tree pin -> BAD (the slot
    #     would resolve compose to a digest the record does not name);
    #   * equal to the reviewed tree pin -> ok.
    # Only the named key is read off the slot — never the whole `.env`, which
    # carries credentials.
    slabelsq() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }
    while IFS='|' read -r stackdir rel ref dig probed_repo dig_var; do
      [ -n "${dig_var:-}" ] || continue
      stack="$(basename "$stackdir")"
      cfile="$ROOT/$stackdir/compose.yaml"
      cname="$(service_container_for "$cfile" "$rel")"
      [ -n "$cname" ] || cname="$stack"
      # Where the stack lives ON THE SLOT: the compose working-dir label the
      # running container carries (compose sets it to the project dir, which is
      # the stack dir when started with -f <stack>/compose.yaml). Fall back to the
      # estate's documented path when the label cannot be read.
      slot_dir="$(run_on_host "docker inspect --format '{{index .Config.Labels \"com.docker.compose.project.working_dir\"}}' $cname" | head -1)"
      if [ -z "$slot_dir" ]; then
        slot_dir="/opt/data-lab/$stack"
        note "$stack: could not read the compose working_dir label — reading $slot_dir/.env"
      fi
      pin_cmd="sed -nE 's|^[[:space:]]*(export[[:space:]]+)?${dig_var}[[:space:]]*=[[:space:]]*||p' $(slabelsq "$slot_dir/.env") 2>/dev/null | tail -1"
      pin="$(run_on_host "$pin_cmd" | tr -d '\r')"
      pin="$(printf '%s' "$pin" | sed -E 's/[[:space:]]+#.*$//; s/^[[:space:]]+//; s/[[:space:]]+$//')"
      SQ="'"
      case "$pin" in
        "$SQ"*"$SQ") pin="${pin#"$SQ"}"; pin="${pin%"$SQ"}" ;;
        '"'*'"')     pin="${pin#\"}"; pin="${pin%\"}" ;;
      esac
      if [ -z "$pin" ]; then
        bad "slot $HOST ($stack): no .env pin — $dig_var is unset or empty in $slot_dir/.env; compose falls back to the tree default ${dig:7:19}…"
        note "The site-local pin exists so a tracked fallback bump cannot move this slot. A"
        note "re-provision starts from a fresh tree and wipes .env (deploy.sh excludes */.env,"
        note "so a normal deploy keeps it); restore it with the stack's pin-image.sh:"
        note "  bash $slot_dir/pin-image.sh sha256:${dig#sha256:}"
      elif ! printf '%s' "$pin" | grep -qE '^sha256:[0-9a-f]{64}$'; then
        bad "slot $HOST ($stack): site-local .env pin $dig_var is not a sha256:<64 hex> digest — compose cannot resolve a valid image"
        note "Fix the value in $slot_dir/.env (pin-image.sh refuses a malformed digest)."
      elif [ "$pin" = "$dig" ]; then
        ok "slot $HOST ($stack): site-local .env pin $dig_var=${dig:7:19}… matches the reviewed tree pin"
      else
        bad "slot $HOST ($stack): site-local .env pin $dig_var disagrees with the reviewed tree pin — .env resolves ${pin:7:19}…, record says ${dig:7:19}…"
        note "With the pin active compose on the slot resolves the .env value, which is not"
        note "the digest in docs/image-pins.lock. Re-pin BOTH the record and the slot, or"
        note "clear the .env pin so compose falls back to the reviewed tree default."
      fi
    done <<< "$(cat "$PINNED_LIST")"
  fi
fi

# --- verdict ----------------------------------------------------------------
if [ -n "$JSON_OUT" ]; then
  {
    printf '{\n  "tree": "%s",\n  "image_lines": %s,\n  "checks": %s,\n  "failures": %s,\n  "warnings": %s,\n' \
      "$ROOT" "$TOTAL" "$CHECKS" "$FAILS" "$WARN_COUNT"
    printf '  "not_probed": %s,\n  "online": %s,\n  "require_digest": %s,\n  "host": "%s",\n  "failed": [' \
      "$NOT_PROBED" "$ONLINE" "$REQUIRE_DIGEST" "$HOST"
    first=1
    for l in ${FAILED_LABELS+"${FAILED_LABELS[@]}"}; do
      [ $first = 1 ] || printf ','
      first=0
      printf '\n    "%s"' "$l"
    done
    printf '\n  ],\n  "verdict": "%s"\n}\n' \
      "$([ "$FAILS" = 0 ] && echo PASS || echo FAIL)"
  } > "$JSON_OUT"
  say ""
  say "  result written to $JSON_OUT"
fi

say ""
if [ "$FAILS" = 0 ]; then
  echo "IMAGE PIN CHECK: PASS ($CHECKS assertions)"
  # A pass that skipped pins must say so on the verdict line too — the assertion count
  # is not the same number as the pin count, and a reader who only looks at the last
  # line must not read "PASS" as "every pin was verified against a registry".
  [ "$NOT_PROBED" = 0 ] || \
    echo "  ($NOT_PROBED pin(s) not probed — registry host supplied per slot; see the NOTE above)" >&2
  exit 0
else
  echo "IMAGE PIN CHECK: FAIL ($FAILS of $CHECKS assertions)" >&2
  for l in ${FAILED_LABELS+"${FAILED_LABELS[@]}"}; do echo "  - $l" >&2; done
  exit 1
fi
