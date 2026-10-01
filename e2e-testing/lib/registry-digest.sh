#!/usr/bin/env bash
# registry-digest.sh — does this digest still resolve in this registry?
#
# Split out of verify-image-pins.sh so the registry protocol lives in one place and
# can be exercised on its own. No docker required: this speaks the registry HTTP
# API directly, because the machine checking the pins is often NOT the machine
# running the images, and because `docker manifest inspect` needs a daemon.
#
# usage: registry-digest.sh <repo> <sha256:…>
#   repo:    fnsys/dockhand | ghcr.io/gethomepage/homepage | quay.io/minio/minio
#   digest:  the digest the compose file pins
#
# exit 0 = the registry still serves that digest
# exit 1 = it does NOT (retired, deleted, or never existed) — caller decides severity
# exit 2 = usage error
#
# The distinction this exists to preserve: "the registry 401s / 404s this image" and
# "the network is down" look identical to a naive check. A pin that cannot be
# re-resolved because the publisher deleted the image is a FACT about the estate
# and needs an owner; a pin that cannot be checked because DNS failed is a broken
# probe and must not be recorded as either. So an HTTP status is a fact and a
# transport failure is an error, and they exit differently.

set -uo pipefail

REPO="${1:-}"; DIGEST="${2:-}"
[ -n "$REPO" ] && [ -n "$DIGEST" ] || { echo "usage: registry-digest.sh <repo> <sha256:…>" >&2; exit 2; }

case "$DIGEST" in sha256:*) ;; *) echo "UNREACHABLE not-a-digest: $DIGEST"; exit 1 ;; esac

ACCEPT='application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.oci.image.manifest.v1+json,application/vnd.docker.distribution.manifest.v2+json'

# Split repo into registry host + path. Anything with a dot or : before the first
# slash is an explicit registry; otherwise it is Docker Hub.
host="registry-1.docker.io"; path="$REPO"
case "${REPO%%/*}" in
  *.*|*:*) host="${REPO%%/*}"; path="${REPO#*/}" ;;
esac

# Defaulted HERE, not only inside the gitea branch: this script runs under
# `set -u`, and an array that is assigned in one case arm and read in the common
# code below is unbound for every other registry. Doing that produced
# "BASIC: unbound variable" on the docker.io and ghcr.io checks, which is worse
# than a cosmetic bug — it turned a working check into a crashed probe, and the
# caller cannot tell a crash from a verdict. Assign once, before the case.
BASIC=()

case "$host" in
  *ghcr.io*)
    auth_url="https://ghcr.io/token?service=ghcr.io&scope=repository:${path}:pull"
    api="https://ghcr.io/v2/${path}"
    ;;
  *quay.io*)
    # quay serves anonymous pulls without a token for public repos; a 401 here is
    # the registry's ANSWER (it refuses this namespace), not a missing credential.
    auth_url=""
    api="https://quay.io/v2/${path}"
    ;;
  *docker.io*|*registry-1.docker.io*)
    auth_url="https://auth.docker.io/token?service=registry.docker.io&scope=repository:${path}:pull"
    api="https://${host}/v2/${path}"
    ;;
  *gitea*)
    # OUR OWN registry (gitea.afastbox.com). It is private by default, and unlike
    # the public registries above it does not hand out an anonymous pull token: it
    # accepts HTTP Basic on the /v2/ endpoint directly. So this is a credentialed
    # check, and the credential comes from the environment, never from argv:
    #
    #   GITEA_REGISTRY_USER   (default: admin)
    #   GITEA_REGISTRY_TOKEN  a token with read access to the package
    #
    # A 401 here is NOT evidence the image is gone, and treating it as such is a
    # trap this script already got burned by once: on 261001 minio's real pin was
    # proven unresolvable upstream, so a plausible-looking "registry says
    # unreachable" for OUR registry would be a checker lie, and the fix for that
    # lie (making the image reachable again) is the opposite of the real one.
    # So with no credential configured we say ERROR-cannot-check and exit 1 with a
    # distinct message; the caller decides, and a missing token never masquerades
    # as a fact about the image. Same rule as the transport-failure case below.
    auth_url=""
    api="https://${host}/v2/${path}"
    if [ -n "${GITEA_REGISTRY_TOKEN:-}" ]; then
      BASIC=(-u "${GITEA_REGISTRY_USER:-admin}:${GITEA_REGISTRY_TOKEN}")
    fi
    ;;
  *)
    auth_url=""
    api="https://${host}/v2/${path}"
    ;;
esac

HDRS=(-H "Accept: $ACCEPT")
if [ -n "$auth_url" ]; then
  tok_body="$(curl -s --max-time 20 "$auth_url")" || { echo "ERROR token-fetch-failed ${host}/${path}"; exit 1; }
  tok="$(printf '%s' "$tok_body" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')"
  if [ -z "$tok" ]; then
    # No token is itself a registry answer for a nonexistent/private repo.
    echo "UNREACHABLE no-token ${host}/${path}"
    exit 1
  fi
  # The token goes into the request header, never into any echo: every message on
  # this script's stdout/stderr is safe to paste into a card or a commit. (An
  # earlier edit "redacted" this line to a literal `***` and silently broke every
  # token-authenticated registry — 401 from Docker Hub and ghcr.io — while the
  # script still exited with a confident UNREACHABLE verdict. Redact the OUTPUT,
  # never the value that is actually sent.)
  HDRS+=(-H "Authorization: Bearer $tok")
fi

body_file="$(mktemp)"; code_file="$(mktemp)"
trap 'rm -f "$body_file" "$code_file"' EXIT

# Do we have a credential for THIS registry? Used only to word the 401 honestly.
# Docker Hub and ghcr.io authenticate by fetching a Bearer token from their own
# auth_url, so reaching here with an empty BASIC does not mean "no credential" —
# only a registry we hit directly with Basic (our Gitea) is in that situation.
# Getting this wrong made a 401 from auth.docker.io (a normal, handled path) print
# the private-registry message.
needs_basic_cred=0
case "$host" in *gitea*) needs_basic_cred=1 ;; esac

# A transport failure and an HTTP status must be distinguishable.
if ! curl -s --max-time 25 -o "$body_file" -w '%{http_code}' \
      "${HDRS[@]}" ${BASIC[@]+"${BASIC[@]}"} "$api/manifests/$DIGEST" > "$code_file" 2>/dev/null; then
  if [ ! -s "$code_file" ]; then
    echo "ERROR transport-failed ${host}/${path} (DNS/TCP/TLS — a broken probe, not a fact)"
    exit 1
  fi
fi
code="$(tr -d ' \n' < "$code_file")"

case "$code" in
  200) echo "OK ${host}/${path}@${DIGEST}"; exit 0 ;;
  401)
    # On a private registry, 401 means "I could not check", not "the image is
    # gone". Saying otherwise would let an unconfigured checker assert that our own
    # published image had been deleted, which is the mirror image of the H6 trap
    # this whole tool exists to avoid.
    if [ "$needs_basic_cred" = 1 ] && [ ${#BASIC[@]} -eq 0 ]; then
      echo "ERROR 401-no-credential ${host}/${path} (registry is private and no credential was supplied — this is NOT evidence the image is missing)"
    else
      echo "UNREACHABLE 401-unauthorized ${host}/${path} (image retired or namespace private)"
    fi
    exit 1 ;;
  404) echo "UNREACHABLE 404-not-found ${host}/${path} (image deleted upstream)"; exit 1 ;;
  403) echo "UNREACHABLE 403-forbidden ${host}/${path}"; exit 1 ;;
  000|"") echo "ERROR no-http-status ${host}/${path} (transport failed — not evidence either way)"; exit 1 ;;
  *)   echo "UNREACHABLE http-$code ${host}/${path}"; exit 1 ;;
esac
