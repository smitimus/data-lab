#!/usr/bin/env bash
# =============================================================================
# check-health-probe.sh — is the health probe IN FORCE the image's own?
#
# RUNS ON THE SLOT, right after a Verisim stack comes up. Called from start.sh,
# so a boot cannot report success while the container has no health probe at all,
# or has one the stack wrote instead of the one the image ships.
#
# WHY THIS EXISTS (kanban t_14321053)
#
# A compose `healthcheck:` does not ADD to the image's HEALTHCHECK — it REPLACES
# it wholesale. That asymmetry is how a slot came to read `up (healthy)` while its
# generator crash-looped: the image's probe learned to ask three questions
# (postgres reachable, a `control.generation_stats` row inside the staleness
# window, supervisor not reporting the generator FATAL/BACKOFF), and every stack
# that declared its own block kept asking only the weakest one it had replaced —
# `pg_isready`, or a stats-row query with no supervisor step. For a generator that
# went FATAL seconds after its last tick, the stack read healthy for the rest of
# the window. Measured on data-lab/verisim-grocery/compose.yaml before this card:
# stats probe, 5-minute window, no step 3.
#
# Deleting the block is the fix, but deletion alone is unverifiable and it has a
# second failure mode: an image that carries NO probe reads `Up` with no health
# status at all. That is silence, not a lie, and silence is what let the original
# incident run for 40 minutes. The tracked fallback pin (1.3.6) is exactly such an
# image — it predates verisim t_59aff4a9 — so "we deleted the block" is not by
# itself a claim about the running container.
#
# So this reads the answer back from docker instead of trusting the tree:
#
#   1. the IMAGE this container runs must carry a HEALTHCHECK
#      (a pin that predates the probe fails here, naming the pin and the remedy)
#   2. the container's health check must be BYTE-IDENTICAL to the image's
#      (a `healthcheck:` block in compose changes the container's, so this is the
#      assertion that catches a reappearing override — including a same-command
#      copy with a different interval, which would drift silently)
#
# Deliberately not a grep for `healthcheck:` in the YAML: this repo's compose
# files DISCUSS the block in comments (and should), so a text match would flag the
# explanation as the defect. The question is what docker is running.
#
# usage: bash scripts/check-health-probe.sh [options]
#   --container NAME   container to ask (default: verisim-grocery)
#   --quiet            print nothing on success
#   --help
# exit 0 = the image carries a probe AND it is the one in force
# exit 1 = it does not (the message names which half is wrong and what fixes it)
# exit 2 = could not ask (no such container, docker unavailable)
# =============================================================================
set -uo pipefail

CONTAINER="verisim-grocery"
QUIET=false

usage() { sed -n '/^# usage:/,/^# exit 2/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
    case "$1" in
        --container) CONTAINER="${2:?--container needs a name}"; shift 2 ;;
        --quiet)     QUIET=true; shift ;;
        --help|-h)   usage; exit 0 ;;
        *) echo "check-health-probe: unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

say()  { $QUIET || echo "$@"; }
fail() { echo "$@" >&2; }

# --- 0. can we ask at all? ---------------------------------------------------
# `docker inspect` on a missing container exits 1; that is "nothing to ask", not a
# verdict about health, so it is a 2 (the convention schema-gate.sh uses).
if ! IMAGE_ID="$(docker inspect "$CONTAINER" --format '{{.Image}}' 2>/dev/null)" \
     || [ -z "$IMAGE_ID" ]; then
    echo "check-health-probe: no container '$CONTAINER' on this host — nothing to ask" >&2
    exit 2
fi

# The container's own config carries the MERGED answer: when compose declares a
# `healthcheck:`, docker writes that over the image's value here. Reading both is
# the whole point — one is the claim, the other is what runs.
if ! IMAGE_PROBE="$(docker image inspect "$IMAGE_ID" --format '{{json .Config.Healthcheck}}' 2>/dev/null)"; then
    echo "check-health-probe: cannot read image $IMAGE_ID on this host — nothing to ask" >&2
    exit 2
fi
if ! CONTAINER_PROBE="$(docker inspect "$CONTAINER" --format '{{json .Config.Healthcheck}}' 2>/dev/null)"; then
    echo "check-health-probe: cannot read $CONTAINER's health config — nothing to ask" >&2
    exit 2
fi

probe_test() { # PROBE_JSON — the Test array, for a message a human can act on
    printf '%s' "$1" | sed -e 's/^.*"Test":\(\[[^]]*\]\).*$/\1/' -e 's/^null$/(none)/'
}

# --- 1. the image must carry a probe ----------------------------------------
# A pin that predates the probe is the fallback-pin trap: nothing in the tree can
# see it, because the tree's default is a digest whose bytes were frozen before
# the probe existed. Name the pin, not the symptom.
if [ -z "$IMAGE_PROBE" ] || [ "$IMAGE_PROBE" = "null" ]; then
    fail "UNHEALTHY BY OMISSION: the image behind '$CONTAINER' carries no HEALTHCHECK."
    fail "  image id : $IMAGE_ID"
    fail "  The stack has no probe to fall back on (a compose block was deleted on"
    fail "  purpose — see verisim-grocery/compose.yaml, t_14321053), so this"
    fail "  container would sit at 'Up' with no health status: silence, not health."
    fail "  Fix: pin a build from verisim >= 100c2bd (the images that carry the"
    fail "  generator-aware probe), e.g."
    fail "      bash verisim-grocery/pin-image.sh sha256:<digest>"
    exit 1
fi

# --- 2. the probe in force must be that one ---------------------------------
# Compare the WHOLE object, not just the command: a copy with the same command and
# a different interval/retries is exactly the silent drift this card is about.
if [ "$CONTAINER_PROBE" != "$IMAGE_PROBE" ]; then
    fail "OVERRIDDEN: the stack is not running the image's health probe."
    fail "  image     : $(probe_test "$IMAGE_PROBE")"
    fail "  container : $(probe_test "$CONTAINER_PROBE")"
    fail "  A 'healthcheck:' block in the stack's compose.yaml REPLACES the image's"
    fail "  HEALTHCHECK instead of extending it, so the deployed stack and the image"
    fail "  disagree about what 'healthy' means. Delete the block from"
    fail "  <stack>/compose.yaml and re-run 'docker compose up -d' for that stack."
    fail "  (The probe itself lives in the image: verisim t_59aff4a9 / 100c2bd.)"
    exit 1
fi

say "healthy probe: $CONTAINER runs the image's own health check — $(probe_test "$IMAGE_PROBE")"
exit 0
