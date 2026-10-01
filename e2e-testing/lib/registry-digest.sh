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
  HDRS+=(-H "Authorization: Bearer $tok")
fi

body_file="$(mktemp)"; code_file="$(mktemp)"
trap 'rm -f "$body_file" "$code_file"' EXIT

# A transport failure and an HTTP status must be distinguishable.
if ! curl -s --max-time 25 -o "$body_file" -w '%{http_code}' \
      "${HDRS[@]}" "$api/manifests/$DIGEST" > "$code_file" 2>/dev/null; then
  if [ ! -s "$code_file" ]; then
    echo "ERROR transport-failed ${host}/${path} (DNS/TCP/TLS — a broken probe, not a fact)"
    exit 1
  fi
fi
code="$(tr -d ' \n' < "$code_file")"

case "$code" in
  200) echo "OK ${host}/${path}@${DIGEST}"; exit 0 ;;
  401) echo "UNREACHABLE 401-unauthorized ${host}/${path} (image retired or namespace private)"; exit 1 ;;
  404) echo "UNREACHABLE 404-not-found ${host}/${path} (image deleted upstream)"; exit 1 ;;
  403) echo "UNREACHABLE 403-forbidden ${host}/${path}"; exit 1 ;;
  000|"") echo "ERROR no-http-status ${host}/${path} (transport failed — not evidence either way)"; exit 1 ;;
  *)   echo "UNREACHABLE http-$code ${host}/${path}"; exit 1 ;;
esac
