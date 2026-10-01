#!/usr/bin/env bash
# verify-registry-recovery.sh — can this host actually REBUILD after a prune?
#
# WHY THIS EXISTS
# ---------------
# A published image that a host cannot pull is not a backup. The MinIO images sat
# in exactly that state for months: pinned in compose, "documented", and present in
# no registry that would serve them. The only copies were two LXC image stores, so
# the question "is minio safe if I prune this host?" had the answer "no, ever" —
# and nobody could tell that from the compose file, which looked perfectly pinned.
#
# This asks the question that actually matters, and it asks the REGISTRY, not the
# local image store, because the local store is exactly what a prune empties:
#
#   For every byte-preservation-critical image this repo depends on:
#     1. does the pinned digest still resolve in a registry?  (can a prune be undone)
#     2. does THIS host hold the image right now?            (what a prune would take)
#     3. the combination -> SAFE / AT RISK / UNPROVEN
#
# The middle state is the one worth having. "The registry has it AND I have it" is
# a normal healthy host. "The registry has it, I do not" is a host that will pull
# on next compose up. "I have it, the registry does not" is the MinIO situation
# from September 2026, and it is the only genuinely dangerous one.
#
# Run it BEFORE any image-evicting command, and note that
# `docker system prune -a` on a slot used to be unrecoverable for minio. It is not
# any more (2026-10-01, t_03f13a8f) — but only because someone published the bytes,
# and this script is what keeps that true instead of a comment in a README.
#
# USAGE
#   bash e2e-testing/verify-registry-recovery.sh [--host <ssh-target>] [--offline] [--quiet]
#
#   --host     also check what a remote host holds (needs --ssh-key or an agent)
#   --offline  skip the registry probe (then UNPROVEN is reported, never SAFE)
#   --quiet    only print the verdict and anything not SAFE
#
# Exit 0 = every critical image is recoverable; 1 = at least one is not.
#
# CREDENTIALS
#   Our Gitea registry is private, so a --host registry check needs
#   GITEA_REGISTRY_TOKEN (and optionally GITEA_REGISTRY_USER). Without it the check
#   reports UNPROVEN, NOT "at risk": an unconfigured probe is not evidence, which
#   is the same rule e2e-testing/lib/registry-digest.sh follows.

set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
HOST=""
SSH_KEY="${SSH_KEY:-}"
OFFLINE=0
QUIET=0
export GITEA_REGISTRY_USER="${GITEA_REGISTRY_USER:-admin}"

while [ $# -gt 0 ]; do
  case "$1" in
    --host)    HOST="$2"; shift 2 ;;
    --ssh-key) SSH_KEY="$2"; shift 2 ;;
    --offline) OFFLINE=1; shift ;;
    --quiet)   QUIET=1; shift ;;
    -h|--help) sed -n '2,40p' "$0"; exit 0 ;;
    *) echo "verify-registry-recovery: unknown argument '$1'" >&2; exit 2 ;;
  esac
done

say()  { [ "$QUIET" = 1 ] || echo "$@"; }
ATRISK=0
UNPROVEN=0
ROWS=0

say "=== registry recovery check"
say "tree:  $ROOT"
say ""

# The critical set: images whose loss stops production. Deliberately NOT "every
# image in the repo" — a lost superset image is an outage, a lost minio image also
# takes a scheduled DAG down, and mixing the two dilutes the alarm. Extend this list
# when another image becomes load-bearing, and say why in a comment.
CRITICAL=(
  "minio/compose.yaml"
  "verisim-grocery/compose.yaml"
)

run_local() { docker "$@" 2>/dev/null; }
run_host() {
  local opts=(-o BatchMode=yes -o ConnectTimeout=12)
  [ -n "$SSH_KEY" ] && opts+=(-i "$SSH_KEY")
  ssh -n "${opts[@]}" "$HOST" "docker $*" 2>/dev/null
}

for rel in "${CRITICAL[@]}"; do
  f="$ROOT/$rel"
  [ -f "$f" ] || { echo "  MISSING $rel" >&2; ATRISK=$((ATRISK+1)); continue; }
  stack="$(basename "$(dirname "$f")")"

  # every image: line in this stack, with its line number
  while IFS= read -r hit; do
    ln="${hit%%:*}"
    ref="$(printf '%s' "${hit#*:}" \
      | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
    case "$ref" in
      *@sha256:*) dig="${ref#*@}"; repo="${ref%@sha256:*}" ;;
      *) echo "  $stack:$ln  NOT PINNED BY DIGEST ($ref) — cannot reason about recovery"
         ATRISK=$((ATRISK+1)); continue ;;
    esac
    ROWS=$((ROWS+1))
    short="${dig:7:12}…"

    # 1. registry recovery. Three outcomes, kept distinct on purpose: OK, BAD (the
    #    registry refuses — a fact about the image) and UNPROVEN (we could not
    #    check). An UNPROVEN image is NOT counted as AT RISK: reporting a broken
    #    probe as "your image is unrecoverable" trains people to ignore the alarm.
    reg_state="UNPROVEN"
    reg=""
    if [ "$OFFLINE" = 1 ]; then
      reg="skipped (--offline)"
    else
      out="$(bash "$HERE/lib/registry-digest.sh" "$repo" "$dig" 2>&1)"
      case "$out" in
        OK*)                 reg="resolves"; reg_state="OK" ;;
        *401-no-credential*) reg="registry is private and no credential was supplied"
                             reg_state="UNPROVEN" ;;
        *transport*|*no-http-status*|*token-fetch*|*ERROR*)
                             reg="probe failed (not evidence): $(printf '%s' "$out" | cut -c1-60)"
                             reg_state="UNPROVEN" ;;
        *)                  reg="DOES NOT RESOLVE — $(printf '%s' "$out" | cut -c1-70)"
                             reg_state="BAD" ;;
      esac
    fi

    # 2. what this host holds
    here_img="no"
    if run_local image inspect "$ref" --format '{{.Id}}' | grep -q '^sha256:'; then
      here_img="yes"
    fi

    # 3. combined verdict
    case "$reg_state" in
      OK)
        if [ "$here_img" = yes ]; then
          verdict="SAFE   (recoverable from the registry; this host also holds it)"
        else
          verdict="SAFE   (recoverable — this host does not hold it and will pull it)"
        fi
        ;;
      BAD)
        verdict="AT RISK (held only here; a prune cannot be undone)"
        ATRISK=$((ATRISK+1))
        ;;
      *)
        verdict="UNPROVEN (could not check the registry; not a claim that it is safe)"
        UNPROVEN=$((UNPROVEN+1))
        ;;
    esac

    printf '  %-18s %-34s %s\n' "$stack:$ln" "${short}" "$verdict"
    say "      repo:     $repo"
    say "      registry: $reg"
    say "      on host:  $here_img"
  done < <(grep -nE '^[[:space:]]*image:' "$f")

  # 4. optional: the remote host
  if [ -n "$HOST" ]; then
    say "      [$HOST]:"
    while IFS= read -r hit; do
      ref="$(printf '%s' "${hit#*:}" \
        | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
      case "$ref" in *@sha256:*) ;; *) continue ;; esac
      if run_host image inspect "$ref" --format '{{.Id}}' | grep -q '^sha256:'; then
        say "        holds  ${ref##*/@}"
      else
        say "        MISSING ${ref##*/@}  <-- it would pull this on next compose up"
      fi
    done < <(grep -nE '^[[:space:]]*image:' "$f")
  fi
  say ""
done

say "critical images checked: $ROWS"
if [ "$ATRISK" = 0 ] && [ "$UNPROVEN" = 0 ]; then
  echo "REGISTRY RECOVERY: SAFE — every critical image is recoverable if this host is pruned"
  exit 0
elif [ "$ATRISK" = 0 ]; then
  echo "REGISTRY RECOVERY: UNPROVEN — nothing is known to be at risk, but $UNPROVEN check(s) could not be completed (see above; set GITEA_REGISTRY_TOKEN)"
  exit 1
else
  echo "REGISTRY RECOVERY: AT RISK — $ATRISK image(s) exist in no reachable registry. Do NOT prune; republish first (see minio/README.md)" >&2
  exit 1
fi
