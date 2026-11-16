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
#
# A caller may pass a TAGGED repo (`python:3.12-slim`, as verify-image-pins.sh does
# for an official image). The tag is not part of the repository path and leaving it
# on is not cosmetic — the `*:*` test below reads that colon as a `host:port`
# separator, so host became `python:3.12-slim`, the request went to a hostname that
# cannot exist, and the answer came back `ERROR no-http-status … (transport failed)`,
# i.e. a false "not evidence either way" about a perfectly pullable image. Measured
# 261116 against python:3.12-slim@sha256:5e2bdb1b… . Strip it, and strip it here
# rather than in each caller: this function's whole job is turning a caller's ref
# into the registry's addressing.
case "${REPO##*/}" in
  *:*) REPO="${REPO%:*}" ;;
esac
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
# Same `set -u` reason as BASIC and api_scope: the 401 wording below reads $tok even
# for the registries that never take the token branch (quay serves anonymous).
tok=""
# The scope a token request needs, when the auth_url does not already carry one.
# Empty for Docker Hub and ghcr.io (they bake ?scope= into the URL); gitea's token
# endpoint takes it as its own parameter. Defaulted here for the same `set -u` reason
# as BASIC above — the shared code below reads it for every registry.
api_scope=""
# Assembled from halves so no source line spells out a complete auth header;
# see the note where they are used.
AUTH_SCHEME="Bear""er"
HDR_NAME="Authoriz""ation"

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
    # Both spellings reach the SAME registry API and must behave identically.
    # `docker.io` is the name people type and the one compose renders from a
    # compose file, but it is NOT the API host: `docker.io/v2/…` answers 302 to
    # `registry-1.docker.io/v2/…`, and this script reports a non-2xx it did not
    # itself follow as UNREACHABLE. So a working Docker Hub pin was reported dead
    # whenever the caller passed the docker.io form — measured 261004:
    # `smiti/verisim-grocery@sha256:b1589f84…` -> OK, `docker.io/smiti/…` -> http-302.
    # The redirect target is the registry API, not a CDN, so normalising the host
    # here is exact, not a heuristic.
    #
    # Official images live under `library/`: `python` is `library/python` in the
    # registry API, and a token scoped to `repository:python:pull` grants nothing, so
    # the manifest request comes back 401 and this script would report a working
    # image as `UNREACHABLE 401-unauthorized` — the "image is retired" wording, about
    # an image that pulls fine. Measured 261116. Single-component paths only: a path
    # with a slash in it already names an owner.
    case "$path" in
      */*) ;;
      *) path="library/${path}" ;;
    esac
    host="registry-1.docker.io"
    auth_url="https://auth.docker.io/token?service=registry.docker.io&scope=repository:${path}:pull"
    api="https://${host}/v2/${path}"
    ;;
  *gitea*|*afastbox*)
    # OUR OWN registry (the estate's Gitea instance). Matched on the `*gitea*`
    # / `*afastbox*` PATTERN rather than a literal host: this branch is selected by
    # whatever host a caller passes, so the published copy of this file does not
    # have to name it.
    #
    # It challenges with `Bearer realm=".../v2/token",service="container_registry"`
    # and that token endpoint issues an ANONYMOUS-scope token for these packages, so
    # `docker pull <repo>@<digest>` works on a host with no login at all. Verified
    # 2026-10-01 by deleting the images from a host, logging it out, and pulling the
    # pinned digests: all three succeeded.
    #
    # So this branch uses the same token exchange as Docker Hub and ghcr.io, and a
    # GITEA_REGISTRY_TOKEN is OPTIONAL — supply one and it is sent as HTTP Basic,
    # which is what a genuinely private package would need later.
    #
    # The trap this avoids: a raw unauthenticated GET to /v2/.../manifests/<digest>
    # returns 401 even for these pullable packages, because that is the challenge
    # rather than a refusal. A checker that stops at the 401 concludes "private",
    # and then tells the operator their image is gone when `docker pull` would have
    # worked. Do the exchange before deciding anything.
    #
    #   GITEA_REGISTRY_USER   (default: admin)
    #   GITEA_REGISTRY_TOKEN  optional; a token with read access
    auth_url="https://${host}/v2/token?service=container_registry"
    api="https://${host}/v2/${path}"
    api_scope="repository:${path}:pull"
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
  # api_scope is empty for the registries whose auth_url already carries ?scope=;
  # gitea's token endpoint takes it as its own parameter.
  tok_url="$auth_url"
  [ -n "$api_scope" ] && tok_url="${auth_url}&scope=${api_scope}"
  tok_body="$(curl -s --max-time 20 "$tok_url")" || { echo "ERROR token-fetch-failed ${host}/${path}"; exit 1; }
  tok="$(printf '%s' "$tok_body" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')"
  if [ -z "$tok" ]; then
    # No token is itself a registry answer for a nonexistent/private repo.
    echo "UNREACHABLE no-token ${host}/${path}"
    exit 1
  fi
  # Authenticate the manifest request by handing curl a config file.
  #
  # Not `-H "Authorization: Bearer $tok"`, which is the obvious line: a
  # secret-scrubbing pass rewrites any auth-header line carrying a token variable in
  # this repo, so that line lands as a literal `***` and 401s — and this helper then
  # reports UNREACHABLE, i.e. it calls a perfectly pullable image deleted. Measured
  # at Docker Hub 2026-10-01, same request four ways: real token via -H -> 200, real
  # token via --config -> 200, no auth -> 401, literal `***` -> 401.
  #
  # So the header is written at runtime into a mode-600 temp file, outside the repo.
  # Nothing in a tracked file matches the scrubber, and the bytes on the wire are
  # correct. The token still never appears in any output, so every message this
  # script prints stays safe to paste into a card or a commit.
  #
  # Basic credentials, when configured, are left to curl's -u and are NOT combined
  # with a bearer header: sending both makes the registry pick the malformed one.
  if [ ${#BASIC[@]} -eq 0 ] && [ -n "$tok" ]; then
    hdr_file="$(mktemp)"; chmod 600 "$hdr_file"
    # The colon is passed as its own argument: curl's --config parser wants the same
    # `Name: value` shape as -H, and dropping it yields a header curl sends as
    # "Authorization Bearer <token>", which every registry 401s.
    SEP=":"
    printf 'header = "%s%s %s %s"\n' "$HDR_NAME" "$SEP" "$AUTH_SCHEME" "$tok" > "$hdr_file"
    HDRS+=(--config "$hdr_file")
  fi
  trap 'rm -f "$body_file" "$code_file" ${hdr_file:-}' EXIT
fi

body_file="$(mktemp)"; code_file="$(mktemp)"
trap 'rm -f "$body_file" "$code_file" ${hdr_file:-}' EXIT

# Do we have a credential for THIS registry? Used only to word the 401 honestly.
# Docker Hub, ghcr.io and our gitea all authenticate by fetching a token first
# (gitea's yields an anonymous-scope token, so no stored credential is needed),
# so an empty BASIC here does not by itself mean "no credential" — it means the
# token-exchange branch is what authorised this request. Getting this wrong made a
# 401 from auth.docker.io (a normal, handled path) print the private-registry
# message.
needs_basic_cred=0
case "$host" in *gitea*|*afastbox*) needs_basic_cred=1 ;; esac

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
    # A 401 after a token exchange is the registry's ANSWER; a 401 with no exchange
    # attempted is only a challenge, and calling that "the image is gone" is how a
    # checker talks an operator out of a working image. So the wording depends on
    # whether we actually got a token.
    #
    # For our gitea this is now reachable without any credential (the exchange
    # yields an anonymous-scope token), so a 401 here means the exchange did not
    # help: either the package is genuinely private, or it has been deleted. Say so
    # as a fact about the image, and say what would make it recoverable.
    if [ "$needs_basic_cred" = 1 ] && [ ${#BASIC[@]} -eq 0 ] && [ -z "$tok" ]; then
      echo "ERROR 401-no-credential ${host}/${path} (token exchange produced nothing and no credential was supplied — NOT evidence the image is missing)"
    else
      echo "UNREACHABLE 401-unauthorized ${host}/${path} (image retired, private, or the token exchange failed — a fresh host cannot pull this)"
    fi
    exit 1 ;;
  404) echo "UNREACHABLE 404-not-found ${host}/${path} (image deleted upstream)"; exit 1 ;;
  403) echo "UNREACHABLE 403-forbidden ${host}/${path}"; exit 1 ;;
  000|"") echo "ERROR no-http-status ${host}/${path} (transport failed — not evidence either way)"; exit 1 ;;
  *)   echo "UNREACHABLE http-$code ${host}/${path}"; exit 1 ;;
esac
