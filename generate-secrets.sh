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
#   2. Generates 6 secret types: Fernet key, shared session secret,
#      Dockhand encryption key, EDW password, MinIO root user + password
#   3. Checks global.env for existing non-placeholder values before generating
#   4. Writes new secrets to global.env via set_env_var (upsert)
#   5. Runs global-env-sync.py to propagate secrets to all 9 service .env files
#
# Usage:
#   bash generate-secrets.sh              # fill absent secrets, AND rotate the
#                                         # three published-default credentials
#                                         # (POSTGRES_PASSWORD, S3_ACCESS_KEY,
#                                         # S3_SECRET_KEY) off their shipped
#                                         # literals — the fresh-clone/upgrade path
#   bash generate-secrets.sh --no-rotate  # fill ONLY absent keys; never replace a
#                                         # published default. For a LIVE host, whose
#                                         # Postgres role and MinIO still hold the
#                                         # old value: rewriting global.env there
#                                         # does not rotate the service, it
#                                         # desynchronises the file from it
#                                         # (t_4a1a8fe2)
#   bash generate-secrets.sh --rotate-all # RESET / RECREATE mode: mint a FRESH
#                                         # value for EVERY secret class — the
#                                         # shared session secret, AIRFLOW_FERNET_KEY,
#                                         # ENCRYPTION_KEY, the universal console
#                                         # password + its aliases, POSTGRES_PASSWORD,
#                                         # the S3 root pair and the Marmot keys —
#                                         # whatever global.env holds now. This is
#                                         # the environment-bootstrap mode: init.sh
#                                         # runs it on a fresh or wiped _conf/ so a
#                                         # new user's env and a reset never carry a
#                                         # shipped default or a pre-reset credential
#                                         # (t_96c6176d). REFUSES (exit 3, nothing
#                                         # written) when stored state exists that the
#                                         # rotation would orphan — a Postgres
#                                         # cluster, Dockhand's DB, CloudBeaver's
#                                         # workspace, Marmot's cluster — or when the
#                                         # source-DB data dir survived and its role
#                                         # still holds a published default. A
#                                         # credential whose state SURVIVED the wipe
#                                         # (the verisim-* dirs, absent from init.sh's
#                                         # wipe list) is KEPT, not rotated.
#   bash generate-secrets.sh --help       # the above, on demand
#
# `--no-rotate` exists because the two populations are genuinely different. A
# host seeded from the published tree must be moved OFF the published superuser
# password (t_521f96b2). A host that is already RUNNING on it has its EDW role
# and its MinIO root user on that value, and neither follows the file: rotating
# the file alone leaves the role on the old password, every consumer reading the
# new one cannot connect, and the failure surfaces later as
#   EDW CREDENTIAL: FAIL — POSTGRES_PASSWORD does not open database "grocery"
# (measured on dev/106, t_4a1a8fe2). A caller that knows the host is live — an
# e2e `--no-wipe` run, a deploy onto a populated slot — asks for --no-rotate and
# gets the absent-key filling without the rotation.
#
# The MinIO root credential is ONE credential made of TWO lines, so --no-rotate
# handles it as a pair rather than key by key:
#   both absent/sentinel  -> both are generated (a consistent fresh pair)
#   both present          -> neither is touched, published defaults included
#   exactly one absent    -> REFUSED (exit 4), nothing written. The missing half
#                            cannot be reconstructed from global.env, and
#                            inventing it would write a pair no process holds —
#                            the same file/service divergence this mode exists to
#                            stop. The recovery is to read the live pair out of
#                            the running container (`docker exec objectstore printenv
#                            RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY`) and write it
#                            back, or to rotate the pair deliberately.
# Under the default (rotating) mode the pair still moves TOGETHER: if either
# member is absent or a published default, both are regenerated, because a
# half-rotated root credential is not a usable MinIO login.
#
# Secrets managed:
#   AIRFLOW_SECRET_KEY      – Airflow webserver session signing (shared)
#   AIRFLOW_JWT_SECRET      – Airflow API JWT signing (shared)
#   SUPERSET_SECRET_KEY     – Superset session signing (shared)
#   POSTGRES_PASSWORD       – EDW superuser password (postgres/superset/dbt-docs)
#   S3_ACCESS_KEY           – MinIO root user
#   S3_SECRET_KEY           – MinIO root password (>= 8 chars, MinIO refuses below)
#   AIRFLOW_FERNET_KEY      – Airflow connection encryption
#   ENCRYPTION_KEY          – Dockhand credential encryption at rest
#   CB_ADMIN_NAME           – CloudBeaver console username
#   CB_ADMIN_PASSWORD       – CloudBeaver console password
#   CONSOLE_PASSWORD        – universal console password (CloudBeaver, Superset,
#                             Airflow, Marmot share this one value; 261220)
#   AIRFLOW_WWW_USER_PASSWORD – Airflow web console admin (t_8bfb10c8)
#   SUPERSET_ADMIN_PASSWORD – Superset admin login (t_8bfb10c8)
#   VERISIM_POSTGRES_PASSWORD – source database password (t_8bfb10c8)
#   MARMOT_ADMIN_PASSWORD   – Marmot catalog admin (alias of CONSOLE_PASSWORD)
#   MARMOT_DB_PASSWORD      – Marmot catalog Postgres role password
#   MARMOT_ENCRYPTION_KEY   – Marmot stored-credential encryption key
#   MARMOT_READER_PASSWORD  – read-only marmot_reader role on the EDW
#
# The last three follow a different rule from everything above: they are APPLIED
# ONCE by their service (first init), so this script FILLS them and never
# rewrites a concrete value — see the block before POSTGRES_PASSWORD. On a host
# that already runs them it adopts what the service .env holds and warns when
# that value is still the published default.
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
#   - --no-rotate gates exactly ONE branch: the rotation of the three concrete
#     published defaults (needs_rotation() below). Every other write is
#     first-time filling of a sentinel/empty key, which a live host cannot be
#     relying on, so it still happens — a live slot that lost a key is repaired,
#     not left broken. Rotating a published default stays the DEFAULT because a
#     host that has never been started on it must not keep it.
#     The MinIO pair is the one place "fill what is absent" is not enough: the
#     access key and the secret are one root credential, so a half-present pair
#     is refused before any write (see the pre-flight below) rather than filled
#     into a state where the file and the running MinIO disagree.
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

# generate_password
# A 32-character password from an alphabet with NO shell/URL/YAML metacharacters.
#
# The charset is the whole point. These values do not stop at global.env — they
# land in a Compose interpolation (${POSTGRES_PASSWORD} inside
# postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/airflow),
# in dbt's profiles.yml, in a shell command on the CLI, and in Superset's
# database URI. base64 (what generate_secret uses) emits '+', '/' and '='; a '+'
# or '/' inside a URL userinfo component is legal but a '?' or '#' would truncate
# it and a ':' or '@' would move the host. Base64 has no ':' or '@', but it can
# carry '=' padding and characters that a naive quoting layer mangles, so this
# avoids base64 entirely: alphanumerics plus '-_' only, which is URL-safe
# unquoted and inert in YAML, shell, SQL and dbt.
generate_password() {
    openssl rand -base64 48 | tr -dc 'A-Za-z0-9_-' | head -c 32
    # head closing the pipe early can SIGPIPE openssl under `set -o pipefail`;
    # a short read is still a valid password, so only a truly empty result fails.
    printf '\n'
}
# Universal console password (261220): one value for CloudBeaver, Superset,
# Airflow and Marmot. 32 chars from the safe alphanumeric alphabet, with at
# least one lower, one upper and one digit guaranteed so it satisfies
# CloudBeaver's restored policy (minLength 8, mixed case, minNumberCount 1) on
# every draw. Uses the same safe charset as generate_password so it survives
# URLs, YAML, shell and SQL.
generate_console_password() {
    python3 - <<'PY'
import secrets, string
groups = (string.ascii_lowercase, string.ascii_uppercase, string.digits)
alphabet = "".join(groups)
pw = [secrets.choice(g) for g in groups] + [secrets.choice(alphabet) for _ in range(29)]
secrets.SystemRandom().shuffle(pw)
print("".join(pw))
PY
}


# generate_s3_access_key
# MinIO's root USER, not a password: 20 chars, same safe charset, >= 3.
# MinIO requires the access key to be at least 3 characters and the secret key
# at least 8; generate_password clears both, and the 8-char floor is asserted in
# the caller (and by e2e-testing/test-secret-defaults.sh) because it is the one
# constraint whose violation stops MinIO from starting at all.
generate_s3_access_key() {
    openssl rand -base64 24 | tr -dc 'A-Za-z0-9_-' | head -c 20
    printf '\n'
}

# MINIO_MIN_SECRET_LEN
# The 8-character floor this repo has always generated for S3_SECRET_KEY. It was
# MinIO's hard minimum — a shorter value left a host whose MinIO never came up, and
# the shipped default is 'adminadmin' rather than 'admin' purely because of it.
# RustFS does not document a floor, but the floor stays: lowering it buys nothing and
# would make a rollback to the MinIO stack unbootable. (t_2c9dfdd8)
MINIO_MIN_SECRET_LEN=8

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

# is_shipped_credential VALUE
# Returns 0 (true) if VALUE is one of the CONCRETE credentials this tree used to
# publish, and which therefore still has to be rotated on an already-provisioned
# host (t_521f96b2).
#
# Why this function exists at all, when global.env now ships sentinels for these
# three keys: a sentinel only fixes hosts seeded from the tree AFTER the change.
# Every live host already seeded from the old tree still holds the concrete
# values in its own site-local global.env, and is_missing() reads a concrete value
# as "this host's real credential" and skips it. That is precisely the failure
# this card exists to close — left here, the published superuser password would
# survive on exactly the hosts that already have it.
#
# So the three values are recognised by plaintext, the way is_shipped_default_key()
# recognises the two key-shaped dummies. Two properties keep this safe:
#   - the list is exact, not a pattern: 'postgres' as a POSTGRES_USER or a database
#     name is legitimate and must not be rewritten;
#   - it is only consulted for the specific key being generated (see
#     is_missing_credential), never as a blanket "is this a default" test, so a
#     generated password that happens to equal a listed value — vanishingly
#     unlikely, but the property is what makes this defensible — cannot cause a
#     re-rotation loop.
#
# NOT here: AIRFLOW_FERNET_KEY / ENCRYPTION_KEY. Those are handled by
# is_shipped_default_key(), which WARNS rather than rotates, because rotating them
# destroys stored state.
is_shipped_credential() {
    local val="$1"
    case "$val" in
        postgres|admin|adminadmin) return 0 ;;
        *)                          return 1 ;;
    esac
}

# is_published_console_default KEY VALUE
# The same rule for the console/source credentials (t_8bfb10c8): the concrete
# literals the service templates used to publish, per key. Defined here beside
# the other classifiers rather than inside the generation flow, because the
# --rotate-all pre-flight needs it BEFORE a single write.
is_published_console_default() {  # is_published_console_default KEY VALUE
    case "$1" in
        AIRFLOW_WWW_USER_PASSWORD|SUPERSET_ADMIN_PASSWORD) [ "$2" = "admin" ] ;;
        VERISIM_POSTGRES_PASSWORD)                         [ "$2" = "verisim" ] ;;
        *) return 1 ;;
    esac
}

# is_missing_credential VALUE
# is_missing() OR is_shipped_credential() — the predicate for the three keys that
# were concrete in the published tree. The first catches a sentinel/empty value
# (a fresh clone); the second catches the concrete published value (a host seeded
# before t_521f96b2).
is_missing_credential() {
    is_missing "$1" && return 0
    is_shipped_credential "$1" && return 0
    return 1
}

# needs_rotation VALUE
# The predicate that actually decides whether one of the three published-default
# credentials is (re)generated, because it is the one place --no-rotate has to
# bite. Default mode: is_missing_credential() — absent OR a published default is
# "not this host's credential yet". Under --no-rotate a published default is NOT
# missing: it IS this host's live credential (the Postgres role and the MinIO
# root user were bootstrapped from it and do not follow the file), so only a
# genuinely absent/sentinel value is filled.
needs_rotation() {
    if [ "${NO_ROTATE:-false}" = true ]; then
        is_missing "$1"
    else
        is_missing_credential "$1"
    fi
}

# describe_credential VALUE
# One word for what VALUE is, for operator-facing messages that must name the
# state of a credential without printing it: absent / published default / set.
describe_credential() {
    if is_missing "$1"; then
        printf 'absent'
    elif is_shipped_credential "$1"; then
        printf 'published default'
    else
        printf 'set'
    fi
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
#
# The trailing-comment strip is NOT cosmetic (t_eee5f92c). `KEY=value  # note`
# means two different things: compose's ${VAR} interpolation strips the comment,
# while docker's env-file parser and any shell reader take everything after `=`
# literally. Live hosts seeded before t_521f96b2 carry
# `S3_ACCESS_KEY=admin   # ${S3_ACCESS_KEY} - MinIO root user (default)`, so a
# literal read is "admin   # …" — which is_missing_credential() does not
# recognise as the published default and silently SKIPS. The rotation then
# reports "already set" and the published key survives on exactly the host it was
# supposed to leave. Strip the comment the way compose does, and strip it on
# every read (the lines are bare after the first rotation; a reader that is only
# correct while its input is formatted one way is the same bug waiting for the
# next edit).
get_env() {
    local file="$1" key="$2"
    # grep returns 1 on no match — swallow it so set -e doesn't abort
    grep "^${key}=" "$file" 2>/dev/null | head -1 | cut -d= -f2- \
        | sed -E 's/[[:space:]]+#.*$//; s/[[:space:]]+$//' || true
}

# conf_dir — the host's runtime data directory. CONF from global.env when it is
# concrete, else $SCRIPT_DIR/_conf — the same resolution scripts/superset-secret-key.sh
# uses for its key ring. --rotate-all's stored-state guard reads it.
conf_dir() {
    local c
    c=$(get_env "$GLOBAL_ENV" CONF)
    if [ -z "$c" ] || [[ "$c" == YOUR_* ]]; then c="${SCRIPT_DIR}/_conf"; fi
    printf '%s' "$c"
}

# is_nonempty_dir PATH — true when PATH is a directory holding at least one entry.
# An empty directory is what init.sh creates before any service starts; it is NOT
# stored state.
is_nonempty_dir() { [ -d "$1" ] && [ -n "$(ls -A "$1" 2>/dev/null)" ]; }

# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------
# Parsed before anything is written: an unrecognised argument must stop the run
# rather than be ignored, because the caller that typed it was asking for a
# behaviour this script did not provide.
MODE=default
for arg in "$@"; do
    case "$arg" in
        --no-rotate)
            [ "$MODE" = rotate-all ] && { echo "generate-secrets.sh: --no-rotate and --rotate-all are mutually exclusive" >&2; exit 2; }
            MODE=no-rotate ;;
        --rotate-all)
            [ "$MODE" = no-rotate ] && { echo "generate-secrets.sh: --no-rotate and --rotate-all are mutually exclusive" >&2; exit 2; }
            MODE=rotate-all ;;
        -h|--help)
            cat <<'USAGE'
generate-secrets.sh — idempotent secret generator for data-lab clones

usage: bash generate-secrets.sh [--no-rotate | --rotate-all]

  (no flag)     fill absent secrets, and rotate the three published-default
                credentials (POSTGRES_PASSWORD, S3_ACCESS_KEY, S3_SECRET_KEY)
                off their shipped literals — the fresh-clone / upgrade path
  --no-rotate   fill ONLY absent keys; keep a published default as it is. For a
                LIVE host: its Postgres role and MinIO root user hold that
                value, and rewriting global.env does not rotate them — it only
                makes the file disagree with the running service.
                S3_ACCESS_KEY/S3_SECRET_KEY are ONE MinIO root credential: an
                entirely absent pair is filled, a pair that is present is kept
                whole, and a HALF-present pair is refused (exit 4, nothing
                written) — read the live pair out of the running container
                instead of inventing the missing half
  --rotate-all  RESET / RECREATE mode: mint a FRESH value for EVERY secret class
                (shared session secret, AIRFLOW_FERNET_KEY, ENCRYPTION_KEY, the
                universal console password and its aliases, POSTGRES_PASSWORD,
                the S3 root pair, the Marmot keys) whatever global.env holds now.
                What init.sh runs on a fresh or wiped _conf/. REFUSES (exit 3,
                nothing written) when stored state exists that the rotation would
                orphan (Postgres/EDW data dir, Dockhand DB, Marmot cluster,
                CloudBeaver workspace), or when the source-DB data dir survived
                and its role still holds a published default. A credential whose
                state SURVIVED the wipe (verisim-* dirs) is KEPT, not rotated.
  -h, --help    this text
USAGE
            exit 0 ;;
        *)  echo "generate-secrets.sh: unknown argument: $arg (try --help)" >&2
            exit 2 ;;
    esac
done
NO_ROTATE=false
ROTATE_ALL=false
[ "$MODE" = no-rotate ] && NO_ROTATE=true
[ "$MODE" = rotate-all ] && ROTATE_ALL=true

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
log "Generate Secrets — idempotent secret generator for data-lab clones"

# --- Pre-flight checks ------------------------------------------------------
if [[ ! -f "$GLOBAL_ENV" ]]; then
    err "global.env not found at $GLOBAL_ENV"
    exit 1
fi

# --- --no-rotate pre-flight: the MinIO root pair is one credential -----------
# Everything below this line that writes can be undone by a re-run EXCEPT a
# half-written MinIO root credential, which no re-run can reconstruct. So the
# pair is judged here, before the first write, and a half-present pair stops the
# run with nothing touched.
#
# Why refuse instead of filling the absent half: MinIO holds its root credential
# in the process, not in the file. If global.env has 'admin' (a published
# default that must be kept under --no-rotate) and no secret, the running MinIO
# has SOME secret that this file no longer records. Generating a fresh one writes
# a pair that no process holds and that the next `docker compose up` would adopt —
# exactly the file/service divergence this mode exists to stop, just with a
# newer value. The missing half is recoverable only from the live container, or
# by rotating the pair deliberately.
if [[ "$NO_ROTATE" == true ]]; then
    S3A_PRE=$(get_env "$GLOBAL_ENV" "S3_ACCESS_KEY")
    S3S_PRE=$(get_env "$GLOBAL_ENV" "S3_SECRET_KEY")
    S3A_PRE_MISSING=false
    is_missing "$S3A_PRE" && S3A_PRE_MISSING=true
    S3S_PRE_MISSING=false
    is_missing "$S3S_PRE" && S3S_PRE_MISSING=true
    if [[ "$S3A_PRE_MISSING" != "$S3S_PRE_MISSING" ]]; then
        err "REFUSING: the object-storage root pair (S3_ACCESS_KEY/S3_SECRET_KEY) is half-present in global.env."
        err "  S3_ACCESS_KEY: $(describe_credential "$S3A_PRE")" \
            "— S3_SECRET_KEY: $(describe_credential "$S3S_PRE")"
        err "  These two lines are ONE credential. A running RustFS holds both in"
        err "  its process, and this file records only half of them, so the run"
        err "  cannot repair the pair without inventing a value the service does"
        err "  not have. Nothing was written."
        err "  Recover the live pair, then write the missing line back:"
        err "    docker exec objectstore printenv RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY"
        err "  Or rotate the pair deliberately: set BOTH in global.env (keeping the"
        err "  published default you meant to keep is not an option on this path),"
        err "  run global-env-sync.py, then recreate objectstore + objectstore-init."
        exit 4
    fi
fi

# --- --rotate-all pre-flight: stored state the rotation would orphan ---------
# --rotate-all replaces keys and passwords that, on an environment that already
# holds data, OTHER processes are pinned to: AIRFLOW_FERNET_KEY decrypts the
# Airflow connection rows in the metadata DB, ENCRYPTION_KEY decrypts Dockhand's
# stored credentials, SUPERSET_SECRET_KEY decrypts `dbs` ciphertext, POSTGRES_
# PASSWORD is the EDW role's password and MARMOT_* are a cluster's. Rewriting
# global.env there does not rotate those services — it orphans the state.
#
# So the mode carries the same rule as t_c575890b: ROTATE ONLY ON A GENUINELY
# FRESH ENVIRONMENT. The predicate is stored state, judged HERE before the first
# write, exactly like the MinIO pair above. Any of the markers is a refusal
# (exit 3, nothing written); no marker is what a fresh clone and an
# `init.sh --wipe` leave behind.
#
# The verisim-* dirs are treated separately because `init.sh --wipe` does NOT
# remove them (they are not in its EXISTING_DIRS list): a slot reset can leave
# the source-database clusters behind, and the role password in them is the one
# initdb bootstrapped from VERISIM_POSTGRES_PASSWORD. So that ONE credential is
# KEPT when its data dir survived, and the run refuses if the file holds a
# published default the surviving role would then disagree with.
VERISIM_STATE=false
if [[ "$ROTATE_ALL" == true ]]; then
    ROTATE_CONF="$(conf_dir)"
    RT_STATE=()
    if is_nonempty_dir "$ROTATE_CONF/postgres/data"; then
        RT_STATE+=("Postgres/EDW data dir ($ROTATE_CONF/postgres/data) holds the EDW + marmot_reader roles, the Airflow metadata DB (AIRFLOW_FERNET_KEY, the www user) and the Superset metadata DB (SUPERSET_SECRET_KEY, the admin user)")
    fi
    if is_nonempty_dir "$ROTATE_CONF/dockhand"; then
        RT_STATE+=("Dockhand data dir ($ROTATE_CONF/dockhand) holds ENCRYPTION_KEY-encrypted credentials")
    fi
    if is_nonempty_dir "$ROTATE_CONF/marmot/pgdata"; then
        RT_STATE+=("Marmot cluster ($ROTATE_CONF/marmot/pgdata) is keyed on MARMOT_ENCRYPTION_KEY and its own MARMOT_DB_PASSWORD role")
    fi
    if [ -e "$ROTATE_CONF/cloudbeaver/workspace/.data" ]; then
        RT_STATE+=("CloudBeaver workspace ($ROTATE_CONF/cloudbeaver/workspace/.data) holds the local auth DB CB_ADMIN_PASSWORD seeded at first init")
    fi
    if [ "${#RT_STATE[@]}" -gt 0 ]; then
        err "REFUSING --rotate-all: stored state exists that the rotation would orphan:"
        for rt_item in "${RT_STATE[@]}"; do
            err "  - $rt_item"
        done
        err "  A fresh value in global.env would leave that state unreadable: the role"
        err "  keeps the old password, the ciphertext keeps the old key. Nothing was written."
        err "  Only a genuinely fresh environment may rotate every class at once:"
        err "    - wipe _conf/ through the reset flow (bash init.sh --wipe) and re-run, or"
        err "    - rotate the affected service deliberately (global.env, 'Secrets')."
        exit 3
    fi
    if is_nonempty_dir "$ROTATE_CONF/verisim-grocery" || is_nonempty_dir "$ROTATE_CONF/verisim-support"; then
        VERISIM_STATE=true
        RT_VS_PW=$(get_env "$GLOBAL_ENV" VERISIM_POSTGRES_PASSWORD)
        if is_missing "$RT_VS_PW" || is_published_console_default VERISIM_POSTGRES_PASSWORD "$RT_VS_PW"; then
            err "REFUSING --rotate-all: the source-database data dirs survived, and"
            err "  VERISIM_POSTGRES_PASSWORD is absent or still a published default — the"
            err "  verisim role in that cluster cannot follow a file write, so rotating here"
            err "  would lock every consumer out of the source DB, and keeping it would ship"
            err "  a published password. Nothing was written."
            err "  Either recreate the source clusters (a data loss — back them up first,"
            err "  then remove $ROTATE_CONF/verisim-grocery and $ROTATE_CONF/verisim-support so"
            err "  the image re-initialises the role), or ALTER ROLE verisim deliberately and"
            err "  write the new value to global.env yourself."
            exit 3
        fi
        info "source-database clusters survived the wipe — VERISIM_POSTGRES_PASSWORD will be KEPT"
    fi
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
# target keys are missing (they should all share the same value). --rotate-all
# mints one unconditionally and overwrites all three (and the at-rest keys below).
NEED_SHARED=false
if [[ "$ROTATE_ALL" == true ]] || is_missing "$SHARED_EXISTING" || is_missing "$AIRFLOW_JWT_EXISTING" || is_missing "$SUPERSET_EXISTING"; then
    NEED_SHARED=true
    SHARED_SECRET=$(generate_secret)
    info "Generated new shared secret"
fi

# AIRFLOW_SECRET_KEY
if [[ "$ROTATE_ALL" == true ]] || is_missing "$SHARED_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "AIRFLOW_SECRET_KEY" "$SHARED_SECRET"
    success "Set AIRFLOW_SECRET_KEY"
    GENERATED=$((GENERATED + 1))
else
    info "AIRFLOW_SECRET_KEY already set — skip"
    # Use existing value for the other shared keys
    SHARED_SECRET="$SHARED_EXISTING"
fi

# AIRFLOW_JWT_SECRET (reuses shared secret)
if [[ "$ROTATE_ALL" == true ]] || is_missing "$AIRFLOW_JWT_EXISTING"; then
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
if [[ "$ROTATE_ALL" == true ]] || is_missing "$SUPERSET_EXISTING"; then
    SUPERSET_ROTATING=true
fi

KEY_TOOL="${SCRIPT_DIR}/scripts/superset-secret-key.sh"
if [ -x "$KEY_TOOL" ]; then
    log "Recording the SUPERSET_SECRET_KEY candidates (at-rest key ring)..."
    bash "$KEY_TOOL" capture || warn "candidate capture failed — the rotation below may be unrecoverable"
    # --rotate-all has already PROVEN the metadata DB holds no ciphertext (the
    # stored-state pre-flight refused otherwise), and the key tool's own guard
    # short-circuits when global.env holds a concrete live key — so asking it here
    # would read "no rotation in progress" over a rotation. Skip it for that mode.
    if [ "$SUPERSET_ROTATING" = true ] && [[ "$ROTATE_ALL" != true ]]; then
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
    if [[ "$ROTATE_ALL" == true ]]; then
        # Fresh/wiped env: the pre-flight proved there is no metadata DB, and
        # `finish` below is skipped, so there is no ciphertext to re-encrypt.
        log "rotate-all: fresh environment — no stored connection secrets to re-encrypt"
    else
        # Not a silent rotation any more: the capture above recorded the outgoing
        # candidates, `finish` below re-encrypts the metadata DB to the new key, and
        # `guard` refused outright if that could not be done. The one case that
        # stays a deliberate step is a host where the old key is already gone —
        # there the stored password has to be re-entered (global.env, Secrets).
        warn "SUPERSET_SECRET_KEY rotated — re-encrypting Superset's stored connection"
        warn "  secrets under the new key (scripts/superset-secret-key.sh finish)."
    fi
else
    info "SUPERSET_SECRET_KEY already set — skip"
fi

# AIRFLOW_FERNET_KEY (unique — not shared)
FERNET_EXISTING=$(get_env "$GLOBAL_ENV" "AIRFLOW_FERNET_KEY")
if [[ "$ROTATE_ALL" == true ]] || is_missing "$FERNET_EXISTING"; then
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
        warn "  On a genuinely FRESH environment (no _conf/ runtime data) 'bash generate-secrets.sh --rotate-all'"
        warn "  mints this key — init.sh does that itself on a fresh or wiped _conf/."
    fi
fi

# ENCRYPTION_KEY (Dockhand — unique)
ENC_EXISTING=$(get_env "$GLOBAL_ENV" "ENCRYPTION_KEY")
if [[ "$ROTATE_ALL" == true ]] || is_missing "$ENC_EXISTING"; then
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
        warn "  On a genuinely FRESH environment (no _conf/ runtime data) 'bash generate-secrets.sh --rotate-all'"
        warn "  mints this key — init.sh does that itself on a fresh or wiped _conf/."
    fi
fi

# --- CONSOLE_PASSWORD: one universal console password (261220) --------------
# The user-facing contract is ONE hand-typed password for every web console on
# the host. It lives in CONSOLE_PASSWORD; the per-service keys (CB_ADMIN_PASSWORD,
# AIRFLOW_WWW_USER_PASSWORD, SUPERSET_ADMIN_PASSWORD, MARMOT_ADMIN_PASSWORD) are
# aliases kept equal on fresh installs. On a host that already has a concrete
# value this script adopts it (preferring CloudBeaver's key) rather than
# generating a value the running consoles would not accept; concrete aliases
# that already disagree are KEPT and named — rotating a live console is a
# deliberate per-service step, not a file edit. --rotate-all is the reset mode
# that DOES replace all of them, with the console services about to re-init.
if [[ "$ROTATE_ALL" == true ]]; then
    set_env_var "$GLOBAL_ENV" "CONSOLE_PASSWORD" "$(generate_console_password)"
    success "Set CONSOLE_PASSWORD (universal console password)"
    GENERATED=$((GENERATED + 1))
elif is_missing "$(get_env "$GLOBAL_ENV" "CONSOLE_PASSWORD")"; then
    console_adopted=""
    for console_cand in CB_ADMIN_PASSWORD SUPERSET_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD MARMOT_ADMIN_PASSWORD; do
        console_val=$(get_env "$GLOBAL_ENV" "$console_cand")
        case "$console_val" in
            ""|GENERATE_ME_*|YOUR_*|admin|verisim|postgres) continue ;;
        esac
        console_adopted="$console_val"
        break
    done
    if [ -n "$console_adopted" ]; then
        set_env_var "$GLOBAL_ENV" "CONSOLE_PASSWORD" "$console_adopted"
        success "Adopted CONSOLE_PASSWORD from an existing console credential"
    else
        set_env_var "$GLOBAL_ENV" "CONSOLE_PASSWORD" "$(generate_console_password)"
        success "Set CONSOLE_PASSWORD (universal console password)"
        GENERATED=$((GENERATED + 1))
    fi
else
    info "CONSOLE_PASSWORD already set — skip"
fi
CONSOLE_PASSWORD_VALUE=$(get_env "$GLOBAL_ENV" "CONSOLE_PASSWORD")
if is_missing "$CONSOLE_PASSWORD_VALUE"; then
    err "CONSOLE_PASSWORD is still a placeholder after generation — refusing to continue"
    exit 1
fi
UNIVERSAL_CONSOLE_KEYS="CB_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD MARMOT_ADMIN_PASSWORD"

# CB_ADMIN_NAME / CB_ADMIN_PASSWORD (CloudBeaver console login — unique, not shared)
CB_NAME_EXISTING=$(get_env "$GLOBAL_ENV" "CB_ADMIN_NAME")
CB_PASS_EXISTING=$(get_env "$GLOBAL_ENV" "CB_ADMIN_PASSWORD")
if [[ "$ROTATE_ALL" == true ]] || is_missing "$CB_NAME_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "CB_ADMIN_NAME" "$(generate_cb_admin_name)"
    success "Set CB_ADMIN_NAME"
    GENERATED=$((GENERATED + 1))
else
    info "CB_ADMIN_NAME already set — skip"
fi
# --rotate-all: the workspace is fresh by precondition (the stored-state guard
# above refused when a CloudBeaver auth DB exists), so the alias is simply set to
# the new universal console password with no "reset the workspace" caveat.
if [[ "$ROTATE_ALL" == true ]]; then
    set_env_var "$GLOBAL_ENV" "CB_ADMIN_PASSWORD" "$CONSOLE_PASSWORD_VALUE"
    success "Set CB_ADMIN_PASSWORD (universal console password)"
    GENERATED=$((GENERATED + 1))
elif is_missing "$CB_PASS_EXISTING"; then
    set_env_var "$GLOBAL_ENV" "CB_ADMIN_PASSWORD" "$CONSOLE_PASSWORD_VALUE"
    success "Set CB_ADMIN_PASSWORD (universal console password)"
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
    if [ "$CB_PASS_EXISTING" != "$CONSOLE_PASSWORD_VALUE" ]; then
        warn "CB_ADMIN_PASSWORD differs from CONSOLE_PASSWORD — KEPT (a live CloudBeaver"
        warn "  workspace holds the value it initialized with; see cloudbeaver/README.md)"
    fi
fi

# --- Service console + source-database credentials (t_8bfb10c8) -------------
# AIRFLOW_WWW_USER_PASSWORD / SUPERSET_ADMIN_PASSWORD / VERISIM_POSTGRES_PASSWORD
# were CONCRETE in the service .env.example templates (`admin`, `admin`,
# `verisim`) until t_8bfb10c8: fill_env copied them verbatim into the service
# .env on every install, and all three authenticated on both slots and in the
# public GitHub mirror.
#
# They are NOT rotated the way POSTGRES_PASSWORD and the MinIO pair are, and the
# difference is not stylistic. Those two are read afresh on every start, so
# rewriting global.env moves the live credential with it once the deliberate
# ALTER USER / container recreate has run. These three are applied ONCE, at
# first initialization:
#   * Airflow creates the www user in `airflow-init` (_AIRFLOW_WWW_USER_CREATE),
#     and the metadata-DB row is what authenticates afterwards;
#   * Superset's `superset fab create-admin` sets the admin row on its first-run
#     container, and superset/setup.py logs in with the same env value — so a
#     stale value does not merely fail a login, it fails the dashboard seed;
#   * the verisim container's Postgres role is bootstrapped from
#     POSTGRES_USER/POSTGRES_PASSWORD by initdb in its data directory.
# Rewriting the FILE on a live host therefore rotates nothing. It makes the file
# disagree with the running service, and the symptom appears later and somewhere
# else (setup.py 401s, or a restarted verisim cannot open its own database).
#
# So the rule for these three is FILL, NEVER REWRITE:
#   * sentinel/empty in global.env -> take the value the owning service .env
#     already holds (a host that predates this key: that file is what its
#     container is running), and only generate when there is nothing to adopt
#     (a genuinely fresh clone, where nothing has initialized yet);
#   * concrete in global.env -> leave it, and say so when it is a published
#     default. Moving a live host off that default means changing the service
#     too, which is the operator window (t_4c96a817), not a file write.
# The one exception is the direction that cannot lose a rotation: if global.env
# still holds a published default while the service .env holds a rotated value,
# the service's value is adopted, because the sync at the end of this script
# would otherwise push the published default over it.
#
# VERISIM_POSTGRES_USER is a ROLE NAME, not a secret (POSTGRES_USER's rule), so
# it is never generated — only its presence is repaired.
#
# is_published_console_default() lives with the other classifiers near the top of
# this file: --rotate-all's pre-flight calls it BEFORE any write.

console_service_env() {  # console_service_env KEY -> the .env that owns the live value
    case "$1" in
        AIRFLOW_WWW_USER_PASSWORD) printf '%s/airflow/.env' "$SCRIPT_DIR" ;;
        SUPERSET_ADMIN_PASSWORD)   printf '%s/superset/.env' "$SCRIPT_DIR" ;;
        VERISIM_POSTGRES_*)        printf '%s/verisim-grocery/.env' "$SCRIPT_DIR" ;;
        MARMOT_ADMIN_PASSWORD)     printf '%s/marmot/.env' "$SCRIPT_DIR" ;;
    esac
}

warn_console_rotation() {  # warn_console_rotation KEY
    warn "  It is a PUBLISHED DEFAULT, and it is live until the service itself changes:"
    case "$1" in
        AIRFLOW_WWW_USER_PASSWORD)
            warn "    Airflow — recreate the www user with the new password (the metadata"
            warn "    DB holds the hash; recreating the container does not change it)." ;;
        SUPERSET_ADMIN_PASSWORD)
            warn "    Superset — 'superset fab reset-password' (or recreate the admin user)"
            warn "    with the new value, then update this file and re-run the sync." ;;
        VERISIM_POSTGRES_PASSWORD)
            warn "    verisim — ALTER ROLE <user> WITH PASSWORD '<new>' in the grocery DB,"
            warn "    then update this file and re-run the sync." ;;
    esac
    warn "  Until then leave the file matching what runs; the rotation window is"
    warn "  kanban t_4c96a817."
}

CONSOLE_KEYS="AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD VERISIM_POSTGRES_PASSWORD MARMOT_ADMIN_PASSWORD"
for console_key in $CONSOLE_KEYS; do
    # --rotate-all: every alias takes the fresh universal console password, except
    # the source-database role password — which is minted fresh ONLY when its
    # cluster is gone, and KEPT when the verisim-* data dirs survived the wipe.
    if [[ "$ROTATE_ALL" == true ]]; then
        if [ "$console_key" = "VERISIM_POSTGRES_PASSWORD" ]; then
            if [ "${VERISIM_STATE:-false}" = true ]; then
                warn "VERISIM_POSTGRES_PASSWORD KEPT — the source-database data dir survived"
                warn "  the wipe, and the verisim role in it is still on this value. Rotating"
                warn "  the file alone would lock every consumer out of the source DB."
                info "KEPT VERISIM_POSTGRES_PASSWORD (surviving source cluster)"
            else
                set_env_var "$GLOBAL_ENV" "$console_key" "$(generate_password)"
                success "Set $console_key"
                GENERATED=$((GENERATED + 1))
            fi
        else
            set_env_var "$GLOBAL_ENV" "$console_key" "$CONSOLE_PASSWORD_VALUE"
            success "Set $console_key (universal console password)"
            GENERATED=$((GENERATED + 1))
        fi
        continue
    fi
    console_current=$(get_env "$GLOBAL_ENV" "$console_key")
    console_env_file="$(console_service_env "$console_key")"
    console_live=""
    [ -f "$console_env_file" ] && console_live=$(get_env "$console_env_file" "$console_key")
    console_env_rel="${console_env_file#"$SCRIPT_DIR"/}"

    if is_missing "$console_current"; then
        if [ -n "$console_live" ] && ! is_missing "$console_live"; then
            # The host predates this key: its service .env is the credential the
            # container is running on, so global.env adopts it instead of
            # inventing one the service would not accept.
            set_env_var "$GLOBAL_ENV" "$console_key" "$console_live"
            if is_published_console_default "$console_key" "$console_live"; then
                warn "$console_key: adopted the value already in ${console_env_rel}."
                warn_console_rotation "$console_key"
            else
                success "Adopted $console_key from ${console_env_rel} (file and service agree)"
            fi
        else
            # Fresh install: console aliases take the universal console password;
            # VERISIM_POSTGRES_PASSWORD is a database role and stays distinct.
            if [ "$console_key" = "VERISIM_POSTGRES_PASSWORD" ]; then
                set_env_var "$GLOBAL_ENV" "$console_key" "$(generate_password)"
            else
                set_env_var "$GLOBAL_ENV" "$console_key" "$CONSOLE_PASSWORD_VALUE"
            fi
            success "Set $console_key"
            GENERATED=$((GENERATED + 1))
        fi
    elif is_published_console_default "$console_key" "$console_current"; then
        if [ -n "$console_live" ] && ! is_missing "$console_live" \
           && ! is_published_console_default "$console_key" "$console_live"; then
            # The file still names the published default but the service has
            # already been rotated: adopt the service's value so the sync below
            # cannot push the default over a working credential.
            set_env_var "$GLOBAL_ENV" "$console_key" "$console_live"
            warn "$console_key: global.env named the published default while"
            warn "  ${console_env_rel} holds a rotated value — adopted the service's value."
        else
            warn "$console_key still holds the published default — KEPT, not rewritten."
            warn_console_rotation "$console_key"
        fi
    else
        info "$console_key already set — skip"
        case "$console_key" in
            AIRFLOW_WWW_USER_PASSWORD|SUPERSET_ADMIN_PASSWORD|MARMOT_ADMIN_PASSWORD)
                if [ "$console_current" != "$CONSOLE_PASSWORD_VALUE" ]; then
                    warn "$console_key differs from CONSOLE_PASSWORD — KEPT (rotate the live"
                    warn "  console deliberately; do not desynchronise a running login by rewrite)"
                fi ;;
        esac
        if [ -n "$console_live" ] && [ "$console_live" != "$console_current" ]; then
            warn "$console_key: global.env and ${console_env_rel} disagree — global.env"
            warn "  is the declaration; the sync below makes the service follow it."
        fi
    fi
done

# VERISIM_POSTGRES_USER — a role NAME, not a credential. Only presence is
# repaired (a name has to be something, and `verisim` is what every consumer and
# every pre-existing data directory already uses).
if is_missing "$(get_env "$GLOBAL_ENV" VERISIM_POSTGRES_USER)"; then
    set_env_var "$GLOBAL_ENV" VERISIM_POSTGRES_USER "verisim"
    success "Set VERISIM_POSTGRES_USER (role name)"
fi

# --- Marmot catalog stack secrets (261220) ----------------------------------
# MARMOT_DB_PASSWORD (its own Postgres), MARMOT_ENCRYPTION_KEY (encrypts stored
# pipeline credentials) and MARMOT_READER_PASSWORD (read-only role on the EDW).
# All three are sentinels in the template. On a live host the value in
# marmot/.env is the one the container is running with, so a missing global key
# ADOPTS that value; a fresh clone generates. MARMOT_ENCRYPTION_KEY is never
# rotated by this script: changing it makes every stored pipeline credential
# unreadable (marmot/README.md explains the backup-and-recreate rotation).
MARMOT_ENV_PATH="$SCRIPT_DIR/marmot/.env"
for marmot_key in MARMOT_DB_PASSWORD MARMOT_ENCRYPTION_KEY MARMOT_READER_PASSWORD; do
    # --rotate-all: mint fresh values for all three. MARMOT_ENCRYPTION_KEY is
    # safe here ONLY because the stored-state guard above refused if the Marmot
    # cluster ($CONF/marmot/pgdata) still exists — the ciphertext it keys is gone.
    if [[ "$ROTATE_ALL" == true ]]; then
        case "$marmot_key" in
            MARMOT_ENCRYPTION_KEY) marmot_new=$(generate_encryption_key) ;;
            *)                     marmot_new=$(generate_password) ;;
        esac
        set_env_var "$GLOBAL_ENV" "$marmot_key" "$marmot_new"
        success "Set $marmot_key"
        GENERATED=$((GENERATED + 1))
        continue
    fi
    marmot_current=$(get_env "$GLOBAL_ENV" "$marmot_key")
    marmot_live=""
    [ -f "$MARMOT_ENV_PATH" ] && marmot_live=$(get_env "$MARMOT_ENV_PATH" "$marmot_key")
    if is_missing "$marmot_current"; then
        if [ -n "$marmot_live" ] && ! is_missing "$marmot_live"; then
            set_env_var "$GLOBAL_ENV" "$marmot_key" "$marmot_live"
            success "Adopted $marmot_key from marmot/.env"
        else
            case "$marmot_key" in
                MARMOT_ENCRYPTION_KEY) marmot_new=$(generate_encryption_key) ;;
                *)                     marmot_new=$(generate_password) ;;
            esac
            set_env_var "$GLOBAL_ENV" "$marmot_key" "$marmot_new"
            success "Set $marmot_key"
            GENERATED=$((GENERATED + 1))
        fi
    else
        info "$marmot_key already set — skip"
        if [ "$marmot_key" = "MARMOT_ENCRYPTION_KEY" ] && [ ${#marmot_current} -lt 32 ]; then
            warn "MARMOT_ENCRYPTION_KEY is only ${#marmot_current} chars — Marmot may refuse it"
        fi
    fi
done

# POSTGRES_PASSWORD (EDW superuser — unique)
# Was a concrete `postgres` in global.env's body, outside this script's scope, so
# every host seeded from the tree ran the EDW superuser on a published password
# (t_521f96b2). It is a sentinel now, so is_missing() sees it as missing.
#
# This is the one generated secret that CANNOT be rotated by writing global.env
# alone: it is the password of a live Postgres role, so the role keeps the old
# password until ALTER USER, and every consumer that reads this file then fails
# to connect. The generated value is still correct to write on a fresh clone
# (where the container bootstraps the role from it) — the warning is about the
# already-provisioned case, and it names the exact sequence.
PG_EXISTING=$(get_env "$GLOBAL_ENV" "POSTGRES_PASSWORD")
PG_GENERATED_HERE=false
if [[ "$ROTATE_ALL" == true ]] || needs_rotation "$PG_EXISTING"; then
    if [[ -n "$PG_EXISTING" && "$ROTATE_ALL" != true ]]; then
        warn "POSTGRES_PASSWORD held a published default — rotating it"
    fi
    if [[ "$ROTATE_ALL" == true ]]; then
        info "Rotating POSTGRES_PASSWORD (rotate-all — no EDW cluster exists to be orphaned)"
    fi
    PG_PASSWORD=$(generate_password)
    if [[ "${#PG_PASSWORD}" -lt 16 ]]; then
        err "generated POSTGRES_PASSWORD is only ${#PG_PASSWORD} chars — refusing to write it"
        exit 1
    fi
    set_env_var "$GLOBAL_ENV" "POSTGRES_PASSWORD" "$PG_PASSWORD"
    success "Set POSTGRES_PASSWORD"
    GENERATED=$((GENERATED + 1))
    PG_GENERATED_HERE=true
else
    info "POSTGRES_PASSWORD already set — skip"
fi

# S3_ACCESS_KEY / S3_SECRET_KEY (object-storage root user + password — unique pair)
# Were concrete `admin` / `adminadmin` in global.env's body (t_521f96b2). Both are
# sentinels now.
#
# Unlike the keys above, rotating this root credential destroys nothing: it
# invalidates previously-issued credentials, which is the intent, and no stored
# ciphertext is keyed on it. So this one is safe to regenerate — the consumer is
# just the objectstore + objectstore-init containers (RustFS since t_2c9dfdd8),
# which read it at start.
S3A_EXISTING=$(get_env "$GLOBAL_ENV" "S3_ACCESS_KEY")
S3S_EXISTING=$(get_env "$GLOBAL_ENV" "S3_SECRET_KEY")
S3A_SHIPPED=false
is_shipped_credential "$S3A_EXISTING" && S3A_SHIPPED=true
S3S_SHIPPED=false
is_shipped_credential "$S3S_EXISTING" && S3S_SHIPPED=true
S3_GENERATED_HERE=false
# The pair is judged as a pair (see the --no-rotate pre-flight above, which has
# already refused a half-present one). Under --no-rotate this branch therefore
# sees either two present values (nothing to do) or two absent ones (fill both).
if [[ "$ROTATE_ALL" == true ]] || needs_rotation "$S3A_EXISTING" || needs_rotation "$S3S_EXISTING"; then
    if [[ "$S3A_SHIPPED" == true || "$S3S_SHIPPED" == true ]]; then
        warn "S3_ACCESS_KEY/S3_SECRET_KEY held a published default — rotating them"
    elif [[ "$ROTATE_ALL" == true ]]; then
        info "Rotating the object-storage root pair (rotate-all)"
    else
        info "Generating the absent MinIO root pair"
    fi
    S3_ACCESS_KEY=$(generate_s3_access_key)
    S3_SECRET_KEY=$(generate_password)
    # The 8-char floor is MinIO's, not ours: below it MinIO REFUSES TO START, so a
    # short key is a host that cannot boot the service at all. Assert it here
    # rather than trusting the generator — the shipped default was ugly precisely
    # because of this constraint, and reproducing that trap is the bug this card
    # exists to close.
    if [[ "${#S3_SECRET_KEY}" -lt "$MINIO_MIN_SECRET_LEN" ]]; then
        err "generated S3_SECRET_KEY is ${#S3_SECRET_KEY} chars, MinIO requires >= ${MINIO_MIN_SECRET_LEN}"
        err "  MinIO would refuse to start. Not writing it — re-run or set it by hand."
        exit 1
    fi
    if [[ "${#S3_ACCESS_KEY}" -lt 3 ]]; then
        err "generated S3_ACCESS_KEY is ${#S3_ACCESS_KEY} chars, MinIO requires >= 3"
        exit 1
    fi
    set_env_var "$GLOBAL_ENV" "S3_ACCESS_KEY" "$S3_ACCESS_KEY"
    set_env_var "$GLOBAL_ENV" "S3_SECRET_KEY" "$S3_SECRET_KEY"
    success "Set S3_ACCESS_KEY (${#S3_ACCESS_KEY} chars)"
    success "Set S3_SECRET_KEY (${#S3_SECRET_KEY} chars, MinIO floor ${MINIO_MIN_SECRET_LEN})"
    GENERATED=$((GENERATED + 2))
    S3_GENERATED_HERE=true
else
    info "S3_ACCESS_KEY already set — skip"
    info "S3_SECRET_KEY already set — skip"
    # A pre-existing short secret key is the historical bug, not a new one: the
    # shipped default was 'adminadmin' because MinIO would not start on 'admin'.
    # Flag it without touching it — it is this host's live credential.
    if [[ -n "$S3S_EXISTING" && "${#S3S_EXISTING}" -lt "$MINIO_MIN_SECRET_LEN" ]]; then
        warn "S3_SECRET_KEY is ${#S3S_EXISTING} chars — below the ${MINIO_MIN_SECRET_LEN}-char floor this repo generates."
        warn "  A server honouring that floor cannot have started on that value, so check"
        warn "  what is actually in objectstore/.env before assuming this is the running credential."
    fi
fi

# --- --no-rotate: report the state the file is actually in --------------------
# A silent keep would be the same class of defect in the other direction: the
# slot still runs a published superuser password and nothing in the log says so.
# Read the values BACK OUT of global.env rather than reusing the pre-run ones —
# the first version of this block decided from what it read before the run and
# then announced "KEPT" about lines the run had just rewritten. A message about
# the end state has to come from the end state.
if [[ "$NO_ROTATE" == true ]]; then
    PG_NOW=$(get_env "$GLOBAL_ENV" "POSTGRES_PASSWORD")
    S3A_NOW=$(get_env "$GLOBAL_ENV" "S3_ACCESS_KEY")
    S3S_NOW=$(get_env "$GLOBAL_ENV" "S3_SECRET_KEY")
    if is_shipped_credential "$PG_NOW"; then
        warn "--no-rotate: POSTGRES_PASSWORD is still the published default — KEPT, not rotated."
        warn "  The running Postgres role holds it, and the role does not follow"
        warn "  global.env. Rewriting the file here would leave every consumer that"
        warn "  reads the new value unable to open the EDW (t_4a1a8fe2). Rotate it"
        warn "  deliberately, in this order:"
        warn "    docker exec postgres psql -U postgres -c \"ALTER USER postgres WITH PASSWORD '<new>';\""
        warn "    then set POSTGRES_PASSWORD in global.env, run global-env-sync.py and"
        warn "    recreate the airflow/superset/dbt-docs/cloudbeaver containers."
    fi
    if is_shipped_credential "$S3A_NOW" || is_shipped_credential "$S3S_NOW"; then
        warn "--no-rotate: S3_ACCESS_KEY/S3_SECRET_KEY still carry a published default — KEPT whole."
        warn "  A running RustFS bootstrapped its root user from those values at start;"
        warn "  changing the file alone would leave the server on the old pair. Rotate"
        warn "  deliberately (change BOTH lines), then:"
        warn "    python3 global-env-sync.py && docker compose -f objectstore/compose.yaml up -d --force-recreate"
        warn "  (objectstore + objectstore-init are the only consumers that read the pair at boot)."
    fi
    if [[ "$S3_GENERATED_HERE" == true ]]; then
        warn "--no-rotate filled an entirely absent object-storage root pair (S3_ACCESS_KEY/S3_SECRET_KEY)."
        warn "  A RustFS that is already running still holds the pair it bootstrapped"
        warn "  with; recreate objectstore + objectstore-init to adopt the values written here. If"
        warn "  this host's object store was already serving, the live pair is authoritative:"
        warn "    docker exec objectstore printenv RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY"
    fi
fi

# --- Rotate-the-live-Postgres warning ----------------------------------------
# Printed only when this run actually replaced POSTGRES_PASSWORD, and only when
# the stack looks provisioned. Superset stores its connection passwords encrypted
# under SUPERSET_SECRET_KEY (separate, warned above); what this credential breaks
# is plain connectivity — every consumer of the EDW URI.
if [[ "$PG_GENERATED_HERE" == true ]] && [[ "$ROTATE_ALL" != true ]]; then
    warn "POSTGRES_PASSWORD was the EDW superuser password of an already-running"
    warn "  Postgres. The new value is in global.env and every service .env, but the"
    warn "  ROLE still has the old password — writing the file is not the rotation."
    warn "  Finish it, in this order:"
    warn "    docker exec postgres psql -U postgres -c \"ALTER USER postgres WITH PASSWORD '\$NEW';\""
    warn "  (needs a local socket/psql superuser path that does not read POSTGRES_PASSWORD)"
    warn "  Then update the consumers that do NOT follow global.env by themselves:"
    warn "    - airflow/dbt/profiles.yml reads env_var('POSTGRES_PASSWORD'), so the"
    warn "      airflow containers must be RECREATED to pick the value up."
    warn "    - superset's stored database URI (dbs row) embeds the old password:"
    warn "      superset set-database-uri -d Grocery -u <uri with the new password>"
    warn "    - the slot's pg-exporter DSNs (/opt/pg-exporter/.env) are rendered from"
    warn "      this file, so the exporter containers do not follow global.env by"
    warn "      themselves. on a deploy, infra closes the loop: scripts/app-layer.sh"
    warn "      step 8c re-renders the slot's own copy with the shipped render-env.sh"
    warn "      and recreates the two exporter containers when the DSN changed, and"
    warn "      scripts/deploy.sh step 4c re-ships those files to any slot"
    warn "      slots.yaml monitoring.postgres declares."
    warn "      after a bare generate-secrets.sh run on a live slot (no deploy),"
    warn "      re-render and recreate them by hand from the infra repo:"
    warn "        bash monitoring/pg-exporter/install.sh --recreate root@<slot-ip>"
    warn "      until then pg_up is 0 on :9187/:9188, and the estate exporter pages"
    warn "      once it has read pg_up 0 for 15 minutes."
    warn "  Restart the affected stacks afterwards. See global.env (Secrets)."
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
#
# --rotate-all skips this BY CONSTRUCTION: its stored-state guard (above) proved
# there is no Postgres data dir, so the Superset metadata DB does not exist and
# there is no ciphertext to re-encrypt. Calling finish there would only write a
# pending marker that makes start.sh's drain wait for a brand-new Superset to
# go healthy (10-15 min) on every reset for nothing.
if [ "${SUPERSET_ROTATING:-false}" = true ] && [ -x "${KEY_TOOL:-}" ]; then
    if [[ "$ROTATE_ALL" == true ]]; then
        log "rotate-all: no metadata DB exists (fresh _conf/) — nothing to re-encrypt"
    else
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
fi

# --- Summary ----------------------------------------------------------------
echo ""
if [[ "$GENERATED" -gt 0 ]]; then
    log "${GENERATED} new secret(s) generated and written to global.env"
else
    log "All secrets already present — nothing to generate"
fi
if [[ "$ROTATE_ALL" == true ]]; then
    log "rotate-all complete — a fresh per-env secret set for a new or reset environment"
    if [ "${VERISIM_STATE:-false}" = true ]; then
        log "VERISIM_POSTGRES_PASSWORD was KEPT (source-database data dir survived the wipe)"
    fi
fi
echo ""
