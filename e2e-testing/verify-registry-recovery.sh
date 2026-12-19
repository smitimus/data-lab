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
SENTINELS=0
ROWS=0

say "=== registry recovery check"
say "tree:  $ROOT"
say ""

# The critical set: images whose loss stops production. Deliberately NOT "every
# image in the repo" — a lost superset image is an outage, a lost object-storage
# image also takes a scheduled DAG down, and mixing the two dilutes the alarm.
# Extend this list when another image becomes load-bearing, and say why in a comment.
#
# 261209 (t_2c9dfdd8): minio/compose.yaml -> objectstore/compose.yaml. Both of that
# stack's pins are PUBLIC now (rustfs + amazon/aws-cli on Docker Hub), so this row
# should report reachable from any host — which is the improvement the swap bought.
CRITICAL=(
  "objectstore/compose.yaml"
  "verisim-grocery/compose.yaml"
)

run_local() { docker "$@" 2>/dev/null; }
run_host() {
  local opts=(-o BatchMode=yes -o ConnectTimeout=12)
  [ -n "$SSH_KEY" ] && opts+=(-i "$SSH_KEY")
  ssh -n "${opts[@]}" "$HOST" "docker $*" 2>/dev/null
}

# Resolve compose interpolation in an image ref, so a ref written with a `${…}`
# group becomes a probeable hostname (the sentinel fixtures use this shape; the
# verisim-grocery registry prefix did until it was retired 261219, t_18b938c5).
#
# Needed because a pin may carry its registry HOST as an env indirection (261004,
# t_868ff102 — the public mirror must not name the estate's internal registry).
# Before this, the raw `${…}` text was handed to
# registry-digest.sh as if it were a host, and every check came back UNPROVEN with
# "probe failed" — which is the script's way of saying "I could not check", so the
# tool silently stopped being able to check the stack it exists to protect.
# (The minio pins that used to share this shape were removed on 261209, t_2c9dfdd8.)
#
# Only the `${VAR}` and `${VAR:-default}` forms are expanded, and only with the
# environment this script was given; an unset var with no default is left alone and
# reported, rather than guessed at. docker compose's own substitution rules are not
# reimplemented here (no nesting, no $VAR, no %VAR%) — a ref using one of those is
# reported UNEXPANDED, which is honest and still safe.
expand_ref() {
  local ref="$1" guard=0
  while [[ "$ref" == *'${'* ]] && [ "$guard" -lt 8 ]; do
    guard=$((guard+1))
    local out="" rest="$ref"
    while [[ "$rest" == *'${'* ]]; do
      out+="${rest%%\$\{*}"
      local body="${rest#*\$\{}"; body="${body%%\}*}"
      if [[ "$body" == *:-* ]]; then
        local name="${body%%:-*}" dflt="${body#*:-}"
        out+="${!name:-$dflt}"
      else
        out+="${!body-}"
      fi
      rest="${rest#*\}}"
    done
    ref="${out}${rest}"
    [[ "$ref" == "${ref//\$\{*/}" ]] && break
  done
  printf '%s' "$ref"
}

for rel in "${CRITICAL[@]}"; do
  f="$ROOT/$rel"
  [ -f "$f" ] || { echo "  MISSING $rel" >&2; ATRISK=$((ATRISK+1)); continue; }
  stack="$(basename "$(dirname "$f")")"

  # every image: line in this stack, with its line number
  while IFS= read -r hit; do
    ln="${hit%%:*}"
    raw_ref="$(printf '%s' "${hit#*:}" \
      | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//; s/[[:space:]]+$//')"
    ref="$(expand_ref "$raw_ref")"
    case "$ref" in
      *@sha256:*) dig="${ref#*@}"; repo="${ref%@sha256:*}" ;;
      *) echo "  $stack:$ln  NOT PINNED BY DIGEST ($ref) — cannot reason about recovery"
         ATRISK=$((ATRISK+1)); continue ;;
    esac
    ROWS=$((ROWS+1))
    short="${dig:7:12}…"
    # Say so when the probe target came from an env value, so a reader knows which
    # host was actually asked — and does not mistake the literal `${…}` for the path.
    if [ "$ref" != "$raw_ref" ]; then
      say "      (registry host from env: $raw_ref -> $repo)"
    fi

    # 1. registry recovery. Three outcomes, kept distinct on purpose: OK, BAD (the
    #    registry refuses — a fact about the image) and UNPROVEN (we could not
    #    check). An UNPROVEN image is NOT counted as AT RISK: reporting a broken
    #    probe as "your image is unrecoverable" trains people to ignore the alarm.
    #
    #    A fourth case, SENTINEL: the ref rendered `registry.invalid`, which is the
    #    committed placeholder for "this slot has not been told where its registry
    #    is" (261004, t_868ff102). That is a configuration gap on THIS host, not a
    #    fact about the image, so it must not be reported as one — probing it can
    #    only ever produce a transport error, and labelling that UNPROVEN implies a
    #    broken probe. It says the one true thing instead: set MINIO_REGISTRY.
    reg_state="UNPROVEN"
    reg=""
    if [ "$repo" != "${repo#registry.invalid/}" ] || [ "$repo" = "registry.invalid" ]; then
      reg_state="SENTINEL"
      reg="this slot has not set MINIO_REGISTRY (the committed default is the unresolvable registry.invalid)"
    elif [ "$OFFLINE" = 1 ]; then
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
    if grep -q '^sha256:' < <(run_local image inspect "$ref" --format '{{.Id}}'); then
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
      SENTINEL)
        # Not an image fact, so not counted as AT RISK or UNPROVEN — but it is not
        # nothing either: this host cannot pull the image, so a prune here is
        # unrecoverable until the variable is set. Reported so the run is not
        # quietly "clean".
        verdict="NOT CONFIGURED (registry host unset on this slot — set MINIO_REGISTRY)"
        SENTINELS=$((SENTINELS+1))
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
      ref="$(expand_ref "$(printf '%s' "${hit#*:}" \
        | sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/[[:space:]]*#.*$//; s/[[:space:]]+$//')")"
      case "$ref" in *@sha256:*) ;; *) continue ;; esac
      if grep -q '^sha256:' < <(run_host image inspect "$ref" --format '{{.Id}}'); then
        say "        holds  ${ref##*/@}"
      else
        say "        MISSING ${ref##*/@}  <-- it would pull this on next compose up"
      fi
    done < <(grep -nE '^[[:space:]]*image:' "$f")
  fi
  say ""
done

say "critical images checked: $ROWS"
if [ "$ATRISK" -gt 0 ]; then
  echo "REGISTRY RECOVERY: AT RISK — $ATRISK image(s) exist in no reachable registry. Do NOT prune; republish first (see objectstore/README.md)" >&2
  [ "$SENTINELS" -gt 0 ] && echo "  (plus $SENTINELS more this slot has not been configured to pull)" >&2
  exit 1
fi
# NOT CONFIGURED is checked before UNPROVEN and reported on its own, because it is
# neither: nothing is at risk and nothing went unchecked — this host has not been
# told where its registry is. Folding it into the UNPROVEN branch printed "UNPROVEN …
# 0 check(s) could not be completed", which reads as a contradiction and buries the
# one instruction that would fix it. Still non-zero: a prune here is unrecoverable.
if [ "$SENTINELS" -gt 0 ]; then
  echo "REGISTRY RECOVERY: NOT CONFIGURED — $SENTINELS image(s) name the unresolvable registry.invalid default, so THIS HOST cannot pull them." >&2
  echo "  the images are not missing; set the registry host the ref interpolates in global.env (no live pin interpolates one since 261209 — see objectstore/README.md)." >&2
  [ "$UNPROVEN" -gt 0 ] && echo "  plus $UNPROVEN check(s) that could not be completed (see above)." >&2
  exit 1
fi
if [ "$UNPROVEN" -eq 0 ]; then
  echo "REGISTRY RECOVERY: SAFE — every critical image is recoverable if this host is pruned"
  exit 0
fi
echo "REGISTRY RECOVERY: UNPROVEN — nothing is known to be at risk, but $UNPROVEN check(s) could not be completed (see above; set GITEA_REGISTRY_TOKEN)"
exit 1
