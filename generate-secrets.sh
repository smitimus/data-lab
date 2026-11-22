#!/usr/bin/env bash
# =============================================================================
# generate-secrets.sh — standalone idempotent secret generator
#
# Extracted from install.sh so existing clones can generate missing secrets
# without re-running a full install. Safe to run repeatedly — skips secrets
# already present in global.env with non-placeholder values.
#
# What it does:
#   1. Detects environment (IP, timezone, install/conf dirs)
#   2. Generates 3 secret types: Fernet key, shared session secret,
#      Dockhand encryption key
#   3. Checks global.env for existing non-placeholder values before generating
#   4. Writes new secrets to global.env via set_env_var (upsert)
#   5. Runs global-env-sync.py to propagate secrets to all 9 service .env files
#
# Secrets managed:
#   AIRFLOW_FERNET_KEY      – Airflow connection encryption
#   AIRFLOW_SECRET_KEY      – Airflow webserver session signing (shared)
#   AIRFLOW_JWT_SECRET      – Airflow API JWT signing (shared)
#   SUPERSET_SECRET_KEY     – Superset session signing (shared)
#   ENCRYPTION_KEY          – Dockhand credential encryption at rest
#   CB_ADMIN_NAME           – CloudBeaver console username
#   CB_ADMIN_PASSWORD       – CloudBeaver console password
#
# Key design:
#   - Secrets go into global.env (not directly into service .env files), so
#     global-env-sync.py owns propagation and won't strip them on next sync.
#   - Shared secret is generated once and reused for AIRFLOW_SECRET_KEY,
#     AIRFLOW_JWT_SECRET, and SUPERSET_SECRET_KEY — matching install.sh.
#   - Placeholder detection: empty, GENERATE_ME_*, and YOUR_* values
#     are treated as "missing". global.env ships its three string secrets as
#     the GENERATE_ME_SECRET sentinel for exactly this reason: the shipped
#     default has to be recognisable, or generation is skipped and the
#     published value survives on every host seeded from the tree
#     (data-lab t_35b04ad9).
#   - The two key-shaped defaults in global.env (AIRFLOW_FERNET_KEY,
#     ENCRYPTION_KEY) cannot be a sentinel — both consumers refuse to start on
#     a malformed key — so they ship as valid, throwaway keys. They are
#     therefore never "missing" and never auto-generated: rotating each one
#     destroys something (stored connection passwords, Dockhand's stored
#     credentials). They are recognised by their plaintext and WARNED about
#     instead — see is_shipped_default_key().
#   - SUPERSET_SECRET_KEY is a sentinel and so IS generated, but it destroys
#     something too: Superset encrypts its stored connection passwords with it,
#     so on an instance that has already provisioned connections the generated
#     value leaves that ciphertext unreadable — silently (login and /health stay
#     green; GET /api/v1/database/ 500s). Until t_002d0cd4 this branch only
#     WARNED, and that warning was the whole of the fix: a tree reset restores
#     the sentinel, the key is regenerated, and the metadata DB survives. It is
#     now enforced through scripts/superset-secret-key.sh — capture the outgoing
#     keys first, REFUSE the rotation when the ciphertext cannot be re-encrypted,
#     and re-encrypt + verify it when it can. Never by disabling encryption and
#     never by clearing dbs.password (that loses the credential).
#   - CB_ADMIN_PASSWORD is a sentinel and IS generated, but it has a different
#     failure mode from every secret above: CloudBeaver applies CB_ADMIN_NAME /
#     CB_ADMIN_PASSWORD only on FIRST workspace initialization, when they seed
#     the local auth provider into a fresh H2 database. On a host whose
#     workspace already exists, generating the value is a NO-OP — the old
#     admin password stays live while global.env and cloudbeaver/.env both claim
#     otherwise. So the generation branch also warns, naming the workspace
#     reset that actually applies it (cloudbeaver/README.md). Wiping the
#     workspace re-initializes auth from the env, but it also discards saved
#     connections and any users created since first init — a deliberate step,
#     never a side effect of running this script.
# =============================================================================

set -euo pipefail

# --- Paths ------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GLOBAL_ENV="${SCRIPT_DIR}/global.env"
SYNC_SCRIPT="${SCRIPT_DIR}/global-env-sync.py"

# --- Colour helpers (when stdout is a terminal) -----------------------------
if [[ -t 1 ]]; then
    bold=$(tput bold); green=$(tput setaf 2); yellow=$(tput setaf 3)
    red=$(tput setaf 1); reset=$(tput sgr0)
else
    bold=; green=; yellow=; red=; reset=
fi

log()     { echo "${bold}[generate-secrets]${reset} $*"; }
success() { echo "  ${green}✓${reset} $*"; }
warn()    { echo "  ${yellow}⚠${reset} $*" >&2; }
err()     { echo "  ${red}✗${reset} $*" >&2; }
info()    { echo "         $*"; }

# --- Secret generators (extracted from install.sh) ---------------------------

# Fernet key: URL-safe base64-encoded 32 random bytes.
# Identical to cryptography.fernet.Fernet.generate_key() but uses only stdlib.
generate_fernet_key() {
    python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
}

# Shared secret: 42 bytes of random, base64-encoded.
# Used by Airflow webserver and Superset for session signing.
generate_secret() {
    openssl rand -base64 42 | tr -d '\n'
}

# Dockhand encryption key: exactly 32 bytes before base64 encoding.
generate_encryption_key() {
    openssl rand -base64 32 | tr -d '\n'
}

# CloudBeaver console username. Not a random blob: it is a name a human types,
# and CloudBeaver's own docs and the stack's homepage tile both show it. Fixed
# at "admin" because renaming the account buys nothing — an attacker who finds
# the console finds it by port, not by guessing usernames — while a random
# username in a README is a support burden. The password is what has to be
# strong. Shipped as GENERATE_ME_SECRET like the others so the generator owns
# the value and a clone can never silently fall back to a literal.
generate_cb_admin_name() {
    printf 'admin'
}

# CloudBeaver console password: 24 characters, 144 bits from the system CSPRNG.
#
# The alphabet is deliberately built to satisfy CloudBeaver's RESTORED policy
# (minLength 8, requireMixedCase true, minNumberCount 1) on every single draw:
# one character is taken from each of lower / upper / digit / '+' and the other
# 20 from the union, then shuffled.
#
# Why not just `openssl rand -base64 18 | tr -d '\n='` and hope: a 24-char
# base64 draw contains a digit only ~98% of the time ((54/64)^24), so roughly
# 1 fresh clone in 50 would generate a password that the service's own policy
# then refuses. That failure is nasty — the generator reports success, the
# value lands in global.env and cloudbeaver/.env, and the symptom is a
# first-login rejection on a brand-new stack. Constructing the guarantees in
# removes the case instead of making it unlikely.
#
# '=' is excluded from the alphabet (it is padding) and '/' in favour of '+', so
# the value survives a URL or a query string as well as a shell variable and a
# compose environment value.
generate_cb_admin_password() {
    python3 - <<'PY'
import secrets, string
groups = (string.ascii_lowercase, string.ascii_uppercase, string.digits, "+")
alphabet = "".join(groups)
pw = [secrets.choice(g) for g in groups]              # guarantees all four
pw += [secrets.choice(alphabet) for _ in range(20)]   # fills out to 24
secrets.SystemRandom().shuffle(pw)
print("".join(pw))
PY
}

# --- Env file helpers --------------------------------------------------------

# set_env_var FILE KEY VALUE
# Upserts a KEY=VALUE line in a .env-style file. If KEY already exists,
# replaces its value; otherwise appends a new line.
set_env_var() {
    local file="$1" key="$2" value="$3"
    if grep -q "^${key}=" "$file" 2>/dev/null; then
        # macOS sed needs '' after -i; Linux doesn't.
        if [[ "$(uname -s)" == "Darwin" ]]; then
            sed -i '' "s|^${key}=.*|${key}=${value}|" "$file"
        else
            sed -i "s|^${key}=.*|${key}=${value}|" "$file"
        fi
    else
        echo "${key}=${value}" >> "$file"
    fi
}

# is_missing VALUE
# Returns 0 (true) if the value should be treated as "not set": empty, starts
# with GENERATE_ME_, or starts with YOUR_.
#
# The sentinel global.env ships for its three string secrets is
# GENERATE_ME_SECRET, which is in this family by design — one vocabulary for
# "this is not a value yet". Its other user is global.env's IP=YOUR_SERVER_IP,
# which the same run replaces with the detected address. Nothing else needs
# adding here for those three: a shipped default that this function does not
# recognise is the bug (it reads as a real secret, generation is skipped, and
# the published value survives).
is_missing() {
    local val="$1"
    [[ -z "$val" ]] && return 0
    [[ "$val" == GENERATE_ME_* ]] && return 0
    [[ "$val" == YOUR_* ]] && return 0
    return 1
}

# is_shipped_default_key VALUE
# Returns 0 (true) if VALUE is one of the two key-shaped shipped defaults that
# global.env carries (AIRFLOW_FERNET_KEY, ENCRYPTION_KEY).
#
# These two are real, valid keys, so is_missing() must NOT call them missing:
# Airflow and Dockhand both refuse to start on a malformed key, which is why
# they cannot be a sentinel like the three string secrets. They are recognised
# by their plaintext instead — both decode to "data-lab-shipped-default-key-00N"
# — so this function stays true to that one convention rather than keeping a
# second copy of the values here.
is_shipped_default_key() {
    local val="$1" decoded
    [[ -z "$val" ]] && return 1
    # urlsafe base64 → standard base64, then decode. Garbage fails the decode.
    decoded=$(printf '%s' "$val" | tr '_-' '/+' | base64 -d 2>/dev/null) || return 1
    [[ "$decoded" == data-lab-shipped-default-key-* ]] && return 0
    return 1
}

# get_env FILE KEY
# Reads the current value of KEY from FILE. Returns empty string if not found.
get_env() {
    local file="$1" key="$2"
    # grep returns 1 on no match — swallow it so set -e doesn't abort
    grep "^${key}=" "$file" 2>/dev/null | head -1 | cut -d= -f2- || true
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
log "Generate Secrets — idempotent secret generator for data-lab clones"

# --- Pre-flight checks ------------------------------------------------------
if [[ ! -f "$GLOBAL_ENV" ]]; then
    err "global.env not found at $GLOBAL_ENV"
    exit 1
fi

if ! command -v openssl &>/dev/null; then
    err "openssl is required but not installed"
    exit 1
fi

if ! command -v python3 &>/dev/null; then
    err "python3 is required but not installed"
    exit 1
fi

# --- Detect environment -----------------------------------------------------
IP=$(ip route get 1.1.1.1 2>/dev/null | awk '{print $7; exit}') || IP="127.0.0.1"
TZ_VAL=$(cat /etc/timezone 2>/dev/null | head -1) || TZ_VAL="America/New_York"
CONF_DIR="${SCRIPT_DIR}/_conf"

info "Detected IP: ${IP}"
info "Detected TZ: ${TZ_VAL}"
info "Install dir: ${SCRIPT_DIR}"
info "Conf dir:    ${CONF_DIR}"

# --- Ensure base env vars are set in global.env -----------------------------
log "Checking base environment variables..."

if is_missing "$(get_env "$GLOBAL_ENV" "IP")"; then
    set_env_var "$GLOBAL_ENV" "IP" "$IP"
    success "Set IP=${IP}"
else
    info "IP already set — skip"
fi

if is_missing "$(get_env "$GLOBAL_ENV" "TZ")"; then
    set_env_var "$GLOBAL_ENV" "TZ" "$TZ_VAL"
    success "Set TZ=${TZ_VAL}"
else
    info "TZ already set — skip"
fi

if is_missing "$(get_env "$GLOBAL_ENV" "STACKS")"; then
    set_env_var "$GLOBAL_ENV" "STACKS" "$SCRIPT_DIR"
    success "Set STACKS=${SCRIPT_DIR}"
else
    info "STACKS already set — skip"
fi

if is_missing "$(get_env "$GLOBAL_ENV" "CONF")"; then
    set_env_var "$GLOBAL_ENV" "CONF" "$CONF_DIR"
    success "Set CONF=${CONF_DIR}"
else
    info "CONF already set — skip"
fi

# --- Generate secrets (only if missing) -------------------------------------
log "Checking secrets..."
GENERATED=0

# Shared secret: used for AIRFLOW_SECRET_KEY, AIRFLOW_JWT_SECRET, SUPERSET_SECRET_KEY
SHARED_EXISTING=$(get_env "$GLOBAL_ENV" "AIRFLOW_SECRET_KEY")
AIRFLOW_JWT_EXISTING=$(get_env "$GLOBAL_ENV" "AIRFLOW_JWT_SECRET")
SUPERSET_EXISTING=$(get_env "$GLOBAL_ENV" "SUPERSET_SECRET_KEY")

# Determine if we need a new shared secret. Generate one if ANY of the three
# target keys are missing (they should all share the same value).
NEED_SHARED=false
if is_missing "$SHARED_EXISTING" || is_missing "$AIRFLOW_JWT_EXISTING" || is_missing "$SUPERSET_EXISTING"; then
    NEED_SHARED=true
    SHARED_SECRET=$(generate_secret)
    info "Generated new shared secret"
fi

# AIRFLOW_SECRET_KEY
if is_missing "$SHARED_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "AIRFLOW_SECRET_KEY" "$SHARED_SECRET"
    success "Set AIRFLOW_SECRET_KEY"
    GENERATED=$((GENERATED + 1))
else
    info "AIRFLOW_SECRET_KEY already set — skip"
    # Use existing value for the other shared keys
    SHARED_SECRET="$SHARED_EXISTING"
fi

# AIRFLOW_JWT_SECRET (reuses shared secret)
if is_missing "$AIRFLOW_JWT_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "AIRFLOW_JWT_SECRET" "$SHARED_SECRET"
    success "Set AIRFLOW_JWT_SECRET"
    GENERATED=$((GENERATED + 1))
else
    info "AIRFLOW_JWT_SECRET already set — skip"
fi

# SUPERSET_SECRET_KEY (reuses shared secret)
#
# This is the one generation branch that can destroy state, and until t_002d0cd4
# it only warned. It is now handed to scripts/superset-secret-key.sh:
#   * capture — record every key that might be the one the metadata DB's
#     ciphertext was written under, BEFORE anything is overwritten. Always, not
#     only when rotating: this is what makes the NEXT reset recoverable.
#   * guard — refuse the rotation outright when stored connection secrets exist
#     and no such key is recorded (exit 3, nothing written). Silence is what
#     cost days on dev/106: the stack looked healthy while every DB call 500'd.
#   * finish — after the sync, re-encrypt to the new key (Superset's own
#     `re-encrypt-secrets`) and verify by decrypting every stored connection, or
#     leave a marker that start.sh drains if Superset is down.
SUPERSET_ROTATING=false
if is_missing "$SUPERSET_EXISTING"; then
    SUPERSET_ROTATING=true
fi

KEY_TOOL="${SCRIPT_DIR}/scripts/superset-secret-key.sh"
if [ -x "$KEY_TOOL" ]; then
    log "Recording the SUPERSET_SECRET_KEY candidates (at-rest key ring)..."
    bash "$KEY_TOOL" capture || warn "candidate capture failed — the rotation below may be unrecoverable"
    if [ "$SUPERSET_ROTATING" = true ]; then
        if ! bash "$KEY_TOOL" guard; then
            err "REFUSING to rotate SUPERSET_SECRET_KEY — see the report above."
            err "  Nothing was written. global.env is unchanged."
            exit 3
        fi
    fi
else
    warn "scripts/superset-secret-key.sh is missing — a SUPERSET_SECRET_KEY rotation"
    warn "  here cannot be re-encrypted, and Superset's stored connection passwords"
    warn "  would become unreadable (see global.env, Secrets)."
fi

if [ "$SUPERSET_ROTATING" = true ]; then
    set_env_var "$GLOBAL_ENV" "SUPERSET_SECRET_KEY" "$SHARED_SECRET"
    success "Set SUPERSET_SECRET_KEY"
    GENERATED=$((GENERATED + 1))
    # Not a silent rotation any more: the capture above recorded the outgoing
    # candidates, `finish` below re-encrypts the metadata DB to the new key, and
    # `guard` refused outright if that could not be done. The one case that
    # stays a deliberate step is a host where the old key is already gone —
    # there the stored password has to be re-entered (global.env, Secrets).
    warn "SUPERSET_SECRET_KEY rotated — re-encrypting Superset's stored connection"
    warn "  secrets under the new key (scripts/superset-secret-key.sh finish)."
else
    info "SUPERSET_SECRET_KEY already set — skip"
fi

# AIRFLOW_FERNET_KEY (unique — not shared)
FERNET_EXISTING=$(get_env "$GLOBAL_ENV" "AIRFLOW_FERNET_KEY")
if is_missing "$FERNET_EXISTING"; then
    FERNET_KEY=$(generate_fernet_key)
    set_env_var "$GLOBAL_ENV" "AIRFLOW_FERNET_KEY" "$FERNET_KEY"
    success "Set AIRFLOW_FERNET_KEY"
    GENERATED=$((GENERATED + 1))
else
    info "AIRFLOW_FERNET_KEY already set — skip"
    if is_shipped_default_key "$FERNET_EXISTING"; then
        warn "AIRFLOW_FERNET_KEY still holds the shipped default. Rotating it is a"
        warn "  deliberate step, not a find/replace: it decrypts connection passwords"
        warn "  stored in the Airflow metadata DB. Export the connections under the old"
        warn "  key, change the key, import them under the new one. See global.env (Secrets)."
    fi
fi

# ENCRYPTION_KEY (Dockhand — unique)
ENC_EXISTING=$(get_env "$GLOBAL_ENV" "ENCRYPTION_KEY")
if is_missing "$ENC_EXISTING"; then
    ENC_KEY=$(generate_encryption_key)
    set_env_var "$GLOBAL_ENV" "ENCRYPTION_KEY" "$ENC_KEY"
    success "Set ENCRYPTION_KEY"
    GENERATED=$((GENERATED + 1))
else
    info "ENCRYPTION_KEY already set — skip"
    if is_shipped_default_key "$ENC_EXISTING"; then
        warn "ENCRYPTION_KEY still holds the shipped default. Rotating it makes"
        warn "  Dockhand's stored credentials unreadable, so write the new value to"
        warn "  global.env AND dockhand/.env: a clone that predates t_35b04ad9 still"
        warn "  marks that line service-specific, and the sync preserves such a line"
        warn "  instead of carrying the change across. See global.env (Secrets)."
    fi
fi

# CB_ADMIN_NAME / CB_ADMIN_PASSWORD (CloudBeaver console login — unique, not shared)
CB_NAME_EXISTING=$(get_env "$GLOBAL_ENV" "CB_ADMIN_NAME")
CB_PASS_EXISTING=$(get_env "$GLOBAL_ENV" "CB_ADMIN_PASSWORD")
if is_missing "$CB_NAME_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "CB_ADMIN_NAME" "$(generate_cb_admin_name)"
    success "Set CB_ADMIN_NAME"
    GENERATED=$((GENERATED + 1))
else
    info "CB_ADMIN_NAME already set — skip"
fi
if is_missing "$CB_PASS_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "CB_ADMIN_PASSWORD" "$(generate_cb_admin_password)"
    success "Set CB_ADMIN_PASSWORD"
    GENERATED=$((GENERATED + 1))
    # This one cannot be a silent write, and the reason is not obvious enough
    # to leave to the reader: CloudBeaver applies CB_ADMIN_NAME /
    # CB_ADMIN_PASSWORD ONLY when it initializes the workspace for the first
    # time — they seed the local auth provider into a brand-new H2 database.
    # On a host whose workspace already exists (any host that has run the
    # stack once), this write changes global.env and cloudbeaver/.env and NOT
    # the live credential, which stays whatever it was at first init. So the
    # value below is correct but inert until the workspace is reset. Say so,
    # loudly, and name the step that actually applies it — otherwise the file
    # and the running service disagree with no error anywhere (t_29683062).
    warn "CB_ADMIN_PASSWORD is applied by CloudBeaver ONLY on first workspace init."
    warn "  If this host's workspace already exists, the password is STILL the"
    warn "  old one until you reset it — the value above changed the env, not"
    warn "  the credential:"
    warn "    cd \${CONF}/cloudbeaver && docker compose down"
    warn "    rm -rf workspace/.data workspace/GlobalConfiguration"
    warn "    docker compose up -d   # re-initializes auth from CB_ADMIN_*"
    warn "  That discards saved connections and any CloudBeaver users created"
    warn "  since first init, so it is a deliberate step — not something this"
    warn "  script does for you. See cloudbeaver/README.md."
else
    info "CB_ADMIN_PASSWORD already set — skip"
fi

# --- Lock down global.env ---------------------------------------------------
# The writes above are in-place sed/append, which PRESERVE the mode, so a host that
# install.sh installed stays 0600 through a rotation. A clone that never ran
# install.sh does not: global.env is tracked 100755, so it arrives world-readable,
# and this script is documented as runnable standalone on an existing clone. Make
# the mode explicit here instead of trusting how the file was created — otherwise a
# rotation on such a host writes live credentials into a world-readable file, and
# global-env-sync.py then copies them into every service .env (t_bec3549f).
if [[ -f "$GLOBAL_ENV" ]]; then
    chmod 600 "$GLOBAL_ENV" || warn "could not chmod 600 $GLOBAL_ENV"
fi

# --- Sync secrets to service .env files -------------------------------------
log "Syncing global env vars to service .env files..."
if [[ -f "$SYNC_SCRIPT" ]]; then
    if python3 "$SYNC_SCRIPT"; then
        success "global-env-sync.py completed"
    else
        warn "global-env-sync.py exited non-zero — secrets are in global.env but may not have propagated"
    fi
else
    warn "global-env-sync.py not found at $SYNC_SCRIPT — secrets written to global.env but not propagated"
fi

# --- Finish a SUPERSET_SECRET_KEY rotation ----------------------------------
# The new key is in global.env and (above) in every service .env, so the running
# Superset no longer matches the ciphertext it just wrote. `finish` recreates
# the container with the new key, re-encrypts every stored connection with
# Superset's own migrator, and verifies the result by decrypting each one. If
# the stack is down it writes a pending marker that start.sh drains, so the
# deferral cannot be forgotten. A failure here is reported as an error, not a
# warning: the instance is unusable for stored connections until it succeeds.
if [ "${SUPERSET_ROTATING:-false}" = true ] && [ -x "${KEY_TOOL:-}" ]; then
    log "Re-encrypting Superset's stored connection secrets under the new key..."
    if bash "$KEY_TOOL" finish; then
        success "Superset at-rest re-encryption complete"
    else
        err "the SUPERSET_SECRET_KEY rotation did NOT re-encrypt the metadata DB."
        err "  Superset cannot read its stored connection passwords until this is"
        err "  repaired: bash scripts/superset-secret-key.sh status   (then 'drain')"
        exit 1
    fi
fi

# --- Summary ----------------------------------------------------------------
echo ""
if [[ "$GENERATED" -gt 0 ]]; then
    log "${GENERATED} new secret(s) generated and written to global.env"
else
    log "All secrets already present — nothing to generate"
fi
echo ""
