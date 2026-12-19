#!/usr/bin/env bash
# pin-image.sh — move the verisim-grocery image pin, the SITE-LOCAL way.
#
# WHY THIS EXISTS (t_66647bbd, 2026-10-25)
#
# The pin used to be a literal digest in `compose.yaml`. That file is TRACKED, and
# a slot runs `git reset --hard origin/main` routinely (every dbt/DAG update, and
# `refresh-slot-tree.sh`). A reset restores the tracked file — so it restores the
# OLD digest, and the next `docker compose up` silently starts an older image.
# On 2026-10-25 that downgrade bootstrapped the data dir with the old `schema.sql`,
# after which the current image could not seed against it at all (`UndefinedColumn:
# column "supplier_id" of relation "products" does not exist`) and crash-looped
# while the old `pg_isready` healthcheck stayed green.
#
# So the digest lives in `verisim-grocery/.env`:
#
#     VERISIM_IMAGE_DIGEST=sha256:<digest>
#
# `.env` is gitignored (`**/.env`), so `git reset --hard` cannot reach it, and
# `global-env-sync.py` keeps a key that is not in `global.env` under
# `# Service-Specific Variables`, so a sync does not eat it either. `compose.yaml`
# interpolates it and falls back to the last digest the repo published.
#
# This script is the only supported way to move the pin. It refuses a digest that
# is neither already on this host nor pullable, because a pin nobody can satisfy is
# a slot that will not start — and it proves the result by asking compose, not by
# trusting the file it just wrote.
#
# USAGE
#   pin-image.sh --show                  what this slot will run, and where from
#   pin-image.sh <sha256:digest>         pin it (must resolve locally or pullably)
#   pin-image.sh <ref>@sha256:<digest>   same, digest taken out of the ref
#   pin-image.sh <repo:tag>              resolve a LOCAL tag to its digest, then pin
#   pin-image.sh --clear                 drop the pin; the tree's default applies
#
# OPTIONS
#   --pull        try `docker pull` before deciding the digest is unavailable
#   --allow-missing  pin a digest that is neither present nor pullable (you are
#                 about to `docker load` it; the slot will not start until you do)
#   --force       re-pin even when the value is unchanged
#
# EXIT  0 pinned / shown  1 refused or verification failed  2 usage
set -euo pipefail

STACK_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$STACK_DIR/.env"
COMPOSE="$STACK_DIR/compose.yaml"
STACK_NAME="verisim-grocery"
IMAGE_PATH="${VERISIM_IMAGE_PATH:-verisim-grocery}"

MODE=pin; SHOW=0; CLEAR=0; PULL=0; ALLOW=0; FORCE=0; ARG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --show)          SHOW=1; shift ;;
    --clear)         CLEAR=1; shift ;;
    --pull)          PULL=1; shift ;;
    --allow-missing) ALLOW=1; shift ;;
    --force)         FORCE=1; shift ;;
    -h|--help)       awk 'NR>1 && /^set /{exit} NR>1 {sub(/^# ?/,""); print}' "$0"; exit 0 ;;
    -*)              echo "pin-image: unknown option '$1'" >&2; exit 2 ;;
    *)               [ -n "$ARG" ] && { echo "pin-image: one ref per run" >&2; exit 2; }
                     ARG="$1"; shift ;;
  esac
done
{ [ "$SHOW" = 1 ] && [ -n "$ARG" ]; } && { echo "pin-image: --show takes no ref" >&2; exit 2; }
{ [ "$SHOW" = 1 ] && [ "$CLEAR" = 1 ]; } && { echo "pin-image: --show and --clear are exclusive" >&2; exit 2; }

[ -f "$COMPOSE" ] || { echo "pin-image: no compose.yaml in $STACK_DIR" >&2; exit 1; }

say()  { printf '  %-11s %s\n' "$1" "$2"; }
die()  { echo "pin-image: $*" >&2; exit 1; }

# The registry prefix the stack composes with. It is PINNED to Docker Hub in
# compose.yaml: the registry-prefix indirection was retired 2026-12-19 (t_18b938c5)
# after the estate registry lane stopped receiving images, so no path in this
# script can select another registry. A stale key left in a slot's `.env` is inert.
REGISTRY_PREFIX="docker.io/smiti"

env_digest() {
  [ -f "$ENV_FILE" ] || { printf ''; return; }
  sed -n 's/^VERISIM_IMAGE_DIGEST=//p' "$ENV_FILE" | tail -1
}

# What compose resolves right now — the only answer that counts.
composed_ref() {
  docker compose -f "$COMPOSE" config --images 2>/dev/null | head -1 || true
}

digest_of_ref() {                      # REF -> sha256:… or ""
  case "$1" in *@sha256:*) printf 'sha256:%s' "${1##*@sha256:}" ;; *) printf '' ;; esac
}

# Resolve a local tag to the digest compose would name, so a caller can pin a tag
# it just built without hunting for the sha. Only RepoDigests produced by a real
# pull/push are usable here; a locally built tag has none until it is pushed.
resolve_ref() {
  local ref="$1" d
  d="$(docker image inspect "$ref" --format '{{range .RepoDigests}}{{println .}}{{end}}' 2>/dev/null | head -1)"
  printf '%s' "$(digest_of_ref "$d")"
}

present_locally() {                    # DIGEST -> 0 if some local image carries it
  local d="$1" ref found
  ref="$REGISTRY_PREFIX/$IMAGE_PATH@$d"
  if docker image inspect "$ref" >/dev/null 2>&1; then return 0; fi
  # Loaded images keep their RepoDigests from `docker save`; match on any of them.
  found="$(docker image ls --no-trunc --digests --format '{{.ID}} {{.Repository}} {{.Digest}}' 2>/dev/null |
           awk -v want="$d" '$3==want {print $1; exit}')"
  [ -n "$found" ]
}

change_note() {                        # DIGEST -> a tag/sha to print beside it
  local d="$1" tag
  tag="$(docker image ls --no-trunc --digests --format '{{.Tag}} {{.Digest}}' 2>/dev/null |
         awk -v want="$d" '$2==want && $1!="<none>" {print $1; exit}')"
  printf '%s' "${tag:-<unnamed on this host>}"
}

# ---- --show ------------------------------------------------------------------
if [ "$SHOW" = 1 ]; then
  REF="$(composed_ref)"
  [ -n "$REF" ] || die "compose could not resolve an image for $STACK_NAME (is .env readable?)"
  D="$(digest_of_ref "$REF")"
  E="$(env_digest)"
  echo "  stack      $STACK_DIR"
  echo "  resolves   $REF"
  if [ -n "$E" ]; then
    echo "  source     .env pin (site-local, reset-proof)"
  else
    echo "  source     the compose default — NO .env pin on this slot"
    echo "             (a reset cannot lose the default, but nothing here records"
    echo "             what this slot was deployed as; pin-image.sh records it)"
  fi
  if [ -n "$D" ] && present_locally "$D"; then
    echo "  on host    yes — $(change_note "$D")"
  else
    echo "  on host    NO — the next 'compose up' would have to pull it"
  fi
  [ -n "$D" ] || die "compose resolved a ref with no digest ($REF) — that is a floating tag"
  exit 0
fi

# ---- --clear -----------------------------------------------------------------
if [ "$CLEAR" = 1 ]; then
  [ -f "$ENV_FILE" ] || { say "clear" "no .env — nothing to clear"; exit 0; }
  if ! grep -q '^VERISIM_IMAGE_DIGEST=' "$ENV_FILE"; then
    say "clear" "no VERISIM_IMAGE_DIGEST in .env — nothing to clear"; exit 0
  fi
  BK="$ENV_FILE.bak-$(date -u +%Y%m%dT%H%M%SZ)"
  cp -p "$ENV_FILE" "$BK"
  python3 - "$ENV_FILE" <<'PY'
import re, sys
path = sys.argv[1]
lines = [l for l in open(path).read().splitlines() if not l.startswith('VERISIM_IMAGE_DIGEST=')]
open(path, 'w').write('\n'.join(lines).rstrip('\n') + '\n')
PY
  say "backup" "$BK"
  say "cleared" "the tree's default pin now applies: $(composed_ref)"
  exit 0
fi

[ -n "$ARG" ] || { echo "pin-image: give a digest, or --show / --clear (--help)" >&2; exit 2; }

# ---- normalise the argument to a digest -------------------------------------
D="$(digest_of_ref "$ARG")"
if [ -z "$D" ]; then
  case "$ARG" in
    sha256:*) D="$ARG" ;;
    *)
      say "resolve" "$ARG -> looking for a local RepoDigest"
      D="$(resolve_ref "$ARG")"
      [ -n "$D" ] || die "'$ARG' is not a digest and this host has no RepoDigest for it.
       A locally built/tagged image has no registry digest until it is pushed.
       Pass the manifest digest explicitly: pin-image.sh sha256:<64 hex>"
      ;;
  esac
fi
case "$D" in
  sha256:*) [ "${#D}" = 71 ] || die "'$D' is not a full sha256 (71 chars, got ${#D})" ;;
  *) die "internal: normalised to '$D', which is not a sha256" ;;
esac

PREFIX="$REGISTRY_PREFIX"
TARGET="$PREFIX/$IMAGE_PATH@$D"

# ---- is the digest real? ----------------------------------------------------
STATE=absent
if present_locally "$D"; then
  STATE=present
elif [ "$PULL" = 1 ]; then
  say "pull" "$TARGET"
  if docker pull "$TARGET" >/dev/null 2>&1 && present_locally "$D"; then
    STATE=pulled
  fi
fi

if [ "$STATE" = absent ] && [ "$ALLOW" != 1 ]; then
  cat >&2 <<EOF
pin-image: REFUSING — $D is neither on this host nor pullable as
           $TARGET

  A pin names bytes. If this host cannot resolve them, the slot does not start
  (and \`pull_policy: missing\` will not chase a manifest that is not there):
  that is the correct outcome for a deploy, but it is not a pin.

  Either
    * land the image first:  docker save <image> | ssh root@<host> docker load
      then re-run this script (it will find it by digest), or
    * let this script fetch it:  pin-image.sh --pull $D, or
    * publish it (verisim CI -> registry) and pin the published digest, or
    * override the check deliberately:  pin-image.sh --allow-missing $D
      (the slot WILL fail \`compose up\` until the bytes arrive — that is the
      point of the block, not a bug).
EOF
  exit 1
fi
[ "$STATE" = absent ] && say "warn" "pinned anyway (--allow-missing): not on this host yet"

# ---- write .env -------------------------------------------------------------
OLD="$(env_digest)"
if [ "$OLD" = "$D" ] && [ "$FORCE" != 1 ]; then
  say "pin" "already $D ($(change_note "$D")) — unchanged"
else
  # init.sh does NOT create this file (it only seeds _conf/). The stack .env comes
  # from its .env.example: by hand, or from install.sh's "Generating .env files"
  # step, which writes every stack's .env from its .env.example and skips the ones
  # that already exist. Name both, with the path filled in — the old wording sent
  # the operator to init.sh, which cannot produce it (t_a6ee505a).
  [ -f "$ENV_FILE" ] || die "no .env in $STACK_DIR — there is nothing to write the pin into.
       init.sh does NOT create it (it only seeds _conf/). Create it first, either
         cp $STACK_DIR/.env.example $ENV_FILE      # then fill the YOUR_* values
       or by running install.sh, whose \"Generating .env files\" step writes every
       stack's .env from its .env.example (existing ones are skipped).
       Then re-run this script."
  BK="$ENV_FILE.bak-$(date -u +%Y%m%dT%H%M%SZ)"
  cp -p "$ENV_FILE" "$BK"
  python3 - "$ENV_FILE" "$D" <<'PY'
"""Set VERISIM_IMAGE_DIGEST in a compose .env without disturbing the rest.

Rewrites the single line in place when it exists, otherwise appends it under the
`# Service-Specific Variables` section that global-env-sync.py maintains — that
section is where a key missing from global.env has to live for the sync to keep
it. Everything else in the file is left byte-for-byte.
"""
import sys

path, digest = sys.argv[1], sys.argv[2]
text = open(path).read()
lines = text.splitlines()
key = 'VERISIM_IMAGE_DIGEST='

for i, line in enumerate(lines):
    if line.startswith(key):
        lines[i] = key + digest
        break
else:
    marker = '# Service-Specific Variables'
    if marker in lines:
        at = lines.index(marker)
        # keep the blank line the sync writes after the marker, then the key
        insert = at + 1
        while insert < len(lines) and not lines[insert].strip():
            insert += 1
        lines.insert(insert, key + digest)
    else:
        if lines and lines[-1].strip():
            lines += ['', marker, '']
        else:
            lines += [marker, '']
        lines.append(key + digest)

open(path, 'w').write('\n'.join(lines) + '\n')
PY
  say "backup" "$BK"
  say "pin" "${OLD:-<none>} -> $D ($(change_note "$D"))"
fi

# ---- prove it, by asking compose rather than the file -----------------------
REF="$(composed_ref)"
if [ "$REF" != "$TARGET" ]; then
  die "compose resolves '$REF', not '$TARGET' — the pin did not take.

       Check $ENV_FILE: VERISIM_IMAGE_DIGEST must be a plain \`sha256:…\` value.
       The registry prefix is pinned to docker.io/smiti in compose.yaml (retired
       prefix indirection, t_18b938c5), so compose can only render
       docker.io/smiti/$IMAGE_PATH@<digest>."
fi
say "verified" "docker compose config --images -> $REF"
cat <<EOF

  Next:
    docker compose -f $COMPOSE up -d --no-deps --force-recreate $STACK_NAME
    bash $STACK_DIR/schema-gate.sh          # does the data dir match this image?
EOF
