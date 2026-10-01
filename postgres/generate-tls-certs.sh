#!/usr/bin/env bash
# =============================================================================
# generate-tls-certs.sh — issue the local CA + server certificate for Postgres
#
# Part of audit H8 (t_2cecee9b). Enables TLS on the shared EDW and makes every
# client in the stack assert `sslmode=verify-full`, so a password captured on
# the wire is not directly replayable and a future move to a remote database
# fails closed instead of silently running in cleartext.
#
# Why a script and not a checked-in certificate:
#   * `_conf/` is gitignored, so a committed key would be a key every clone
#     shares. One CA per host is the point — it is what makes verify-full
#     meaningful.
#   * Nothing here talks to an external CA, so a fresh slot needs no network,
#     no account and no manual step. install.sh calls init.sh, init.sh calls
#     this: `init.sh && start.sh` is the whole procedure.
#
# Idempotent: an existing, unexpired cert for the current SAN set is kept.
# `--force` reissues. Sanity-checking expiry matters here — Postgres does NOT
# refuse to start on an expired certificate, it starts happily and every
# verify-full client then fails, which reads as "TLS broke" long after the real
# cause.
#
# Two constraints are NOT obvious and cost a probe container to find
# (measured on CT106 dev, 2026-10-01, postgres:18):
#
#   1. The key must be 0600 AND owned by the postgres uid (999 in the official
#      image). A root-owned 0600 key gives
#      `FATAL: could not load server certificate file: Permission denied`,
#      because the server drops to uid 999 before reading it.
#   2. The key must NOT be group/world readable, or the server refuses with
#      `FATAL: private key file ... has group or world access`.
#      The only combination that starts is 0600-as-uid-999.
#      Hence `chown` + `chmod` below, and why install.sh cannot simply copy.
#
# Output (all under $CONF/postgres/tls, all gitignored via _conf/):
#   ca.crt            — trust anchor, copied read-only into every client
#   server-combined.pem — server.crt + server.key concatenated, 0600 uid 999
#
# usage: bash postgres/generate-tls-certs.sh [--force]
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# CONF is resolved the same way init.sh and the compose files resolve it, so
# this script writes to the directory the container actually mounts whether it
# is run from the repo, from init.sh, or from a test copy.
CONF="${CONF:-$ROOT/_conf}"
TLS_DIR="$CONF/postgres/tls"

# The postgres uid inside the official image. Override for a custom image.
PG_UID="${POSTGRES_TLS_UID:-999}"
PG_GID="${POSTGRES_TLS_GID:-999}"

FORCE=false
[[ "${1:-}" == "--force" ]] && FORCE=true

if [[ -t 1 ]]; then
    bold=$(tput bold); green=$(tput bold)$(tput setaf 2); yellow=$(tput setaf 3)
    red=$(tput setaf 1); reset=$(tput sgr0)
else
    bold=; green=; yellow=; red=; reset=
fi
log()     { echo "${bold}[generate-tls-certs]${reset} $*"; }
success() { echo "  ${green}✓${reset} $*"; }
warn()    { echo "  ${yellow}⚠${reset} $*" >&2; }
err()     { echo "  ${red}✗${reset} $*" >&2; exit 1; }

command -v openssl >/dev/null 2>&1 || err "openssl is required but not installed"

# -----------------------------------------------------------------------------
# Idempotency — keep a cert that is still valid and still covers the SANs.
# -----------------------------------------------------------------------------
# The SAN list is the certificate's whole contract with the clients: they
# connect as the SERVICE NAME `postgres` over the compose network, and a cert
# without DNS:postgres makes verify-full fail with a hostname mismatch even
# though the CA is trusted. 127.0.0.1 and localhost are included because the
# published port 5432 is reachable from the host itself (CloudBeaver's JDBC
# datasource, e2e tests and any psql on the box all use 127.0.0.1).
REQUIRED_SANS="DNS:postgres, DNS:localhost, IP Address:127.0.0.1"

cert_is_current() {
    local crt="$TLS_DIR/server-combined.pem"
    [[ -f "$crt" ]] || return 1
    # Expiry: openssl exits non-zero on a bad/absent cert, so guard it.
    openssl x509 -in "$crt" -noout -checkend 86400 >/dev/null 2>&1 || return 1
    # SAN comparison: openssl prints
    #   X509v3 Subject Alternative Name:
    #       DNS:postgres, DNS:localhost, IP Address:127.0.0.1
    # so the list lives on the SECOND line and carries "IP Address:", not
    # "IP:". Matching the wrong spelling here made this function always false,
    # which meant every init.sh re-issued the certificate — a silent rotation
    # that invalidates every client on each redeploy. Compare against the
    # normalised string.
    local sans
    sans=$(openssl x509 -in "$crt" -noout -ext subjectAltName 2>/dev/null | tail -n +2 | tr -d ' \n')
    for san in "DNS:postgres" "DNS:localhost" "IPAddress:127.0.0.1"; do
        [[ "$sans" == *"$san"* ]] || return 1
    done
    return 0
}

if [[ "$FORCE" == false ]] && cert_is_current; then
    log "Certificate is current (valid >24h, SANs present) — keeping it."
    log "  Server: $TLS_DIR/server-combined.pem"
    log "  Trust anchor: $TLS_DIR/ca.crt"
    echo ""
    exit 0
fi

mkdir -p "$TLS_DIR"
cd "$TLS_DIR"

# -----------------------------------------------------------------------------
# Issue CA + server cert.
# -----------------------------------------------------------------------------
log "Issuing local CA and server certificate in ${TLS_DIR}"

# 10 years. A home-lab EDW that outlives its CA would fail every client at once
# and the failure mode (a pile of "certificate verify failed") points at the
# clients rather than at an expired root. Long enough to be a non-event.
DAYS=3650

cat > "$TLS_DIR/ext.cnf" <<'EOF'
# Server cert extensions (audit H8, t_2cecee9b).
#
# basicConstraints=CA:FALSE is what makes the leaf unusable as a CA, so a
# stolen server key cannot mint certificates the stack would trust.
# extendedKeyUsage=serverAuth keeps the same leaf from being accepted as a
# client cert. Both are free here and both are the reason to bother with an
# extfile rather than signing a bare CSR.
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:postgres,DNS:localhost,IP:127.0.0.1
EOF

# CN is retained for older libpq, but it is the SANs that verify-full checks.
# -addext keeps the CA self-describing without a config file.
openssl req -new -x509 -nodes -days "$DAYS" -keyout ca.key -out ca.crt \
    -subj "/CN=data-lab-ca" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null \
    || err "CA generation failed"

openssl req -new -nodes -keyout server.key -out server.csr \
    -subj "/CN=postgres" 2>/dev/null \
    || err "server CSR generation failed"

openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days "$DAYS" -out server.crt -extfile ext.cnf 2>/dev/null \
    || err "server certificate signing failed"

# One combined file: Postgres is happy to read the cert and the key from the
# same path, which halves the permission surface (see header note 2).
cat server.crt server.key > server-combined.pem

# -----------------------------------------------------------------------------
# Ownership/permissions — the part that silently breaks the server.
# -----------------------------------------------------------------------------
# 0600 and owned by the postgres uid. Anything else and the server refuses to
# start; see header notes 1 and 2 for the exact errors.
chmod 600 ca.key server.key server-combined.pem
chmod 644 ca.crt server.crt
if chown "$PG_UID:$PG_GID" server.key server-combined.pem 2>/dev/null; then
    :
else
    # Not root, or no such uid on this host. The files still work if this
    # script runs as the postgres uid, so warn rather than abort — but say it,
    # because the symptom otherwise shows up as a postgres that will not start.
    warn "could not chown to ${PG_UID}:${PG_GID} (need root, or run as that uid)."
    warn "  Postgres runs as uid ${PG_UID}; if the key is not owned by it the"
    warn "  server fails to start with 'could not load server certificate file'."
fi

# The CA is copied into client containers, so it must stay world-readable.
chmod 644 ca.crt

# Remove the private material that has no business lying around: ca.key can mint
# certificates the stack trusts, and the CSR/serial are build intermediates.
rm -f ca.key server.csr ca.srl ext.cnf

log "Issued:"
openssl x509 -in server-combined.pem -noout -subject -enddate | sed 's/^/  /'
echo "  SANs: $(openssl x509 -in server-combined.pem -noout -ext subjectAltName | tail -1 | xargs)"
echo "  key:  $(stat -c '%a %u:%g' server-combined.pem 2>/dev/null || stat -f '%Lp %u:%g' server-combined.pem)"
echo ""
echo "Trust anchor for clients: $TLS_DIR/ca.crt"
echo ""
echo "Next: the compose files must reference these paths, and the Postgres"
echo "container must be recreated for the ssl_* settings to take effect —"
echo "they are server start parameters, with no reload:"
echo "  cd $ROOT && docker compose -f postgres/compose.yaml up -d --force-recreate postgres"
echo ""
success "done"