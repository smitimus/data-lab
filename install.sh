#!/usr/bin/env bash
# Exit immediately on error (-e), treat unset variables as errors (-u),
# and propagate pipe failures so a failed left-hand command isn't silently swallowed (-o pipefail).
set -euo pipefail

# =============================================================
# Data Lab — One-Liner Installer
# What this does:
#   1.  Check OS (warn if not Debian/Ubuntu)
#   2.  Install Docker Engine if not present
#   3.  Clone smitimus/data-lab to /opt/data-lab
#   4.  Auto-detect server IP and Docker GID
#   5.  Generate secrets (Fernet, JWT, Superset key, Dockhand key, CloudBeaver
#       console login, EDW superuser password, MinIO root key pair, and the
#       Airflow / Superset / verisim console+source passwords — t_8bfb10c8)
#   6.  Generate all .env files from .env.example templates
#   7.  Run global-env-sync.py to propagate globals
#   8.  Run init.sh (seed _conf/ dirs)
#   9.  Run start.sh (bring up all stacks)
#   10. Wait for Dockhand, then auto-adopt all stacks
#   11. Launch background job: wait for Superset, then run the scripted dashboard
#       seed — but only once the marts exist. Before the first `transform` its
#       datasets have no tables behind them and the charts land unable to render,
#       so the seed DEFERS there and names the re-run command
#       (`install.sh --dashboards-only`, see the block above main).
#   12. Print service table with URLs and default credentials
# =============================================================

# GitHub repo to clone and the preferred install location.
# FALLBACK_DIR is used if /opt is not writable by the current user.
# INSTALL_DIR can be overridden from the environment — `--dashboards-only` uses
# that (and FALLBACK_DIR) to find the tree it is re-running the seed against.
REPO_URL="https://github.com/smitimus/data-lab.git"
INSTALL_DIR="${INSTALL_DIR:-/opt/data-lab}"
FALLBACK_DIR="${HOME}/data-lab"

# AUTO_YES=true skips all interactive prompts (set via -y / --yes flag).
# Used for automated testing; equivalent to pressing Enter/Y at every prompt.
# DASHBOARDS_ONLY=1 (--dashboards-only) runs just the dashboard seed + the gates
# against an already-installed host; see the block above main.
AUTO_YES=false
DASHBOARDS_ONLY=0
for arg in "$@"; do
  case "$arg" in
    -y|--yes)          AUTO_YES=true ;;
    --dashboards-only) DASHBOARDS_ONLY=1 ;;
  esac
done

# ANSI color codes for terminal output. NC = No Color (reset).
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BOLD='\033[1m'; NC='\033[0m'

# Logging helpers: log (green info), warn (yellow warning), err (red fatal).
log()  { echo -e "${GREEN}[data-lab]${NC} $*"; }
warn() { echo -e "${YELLOW}[data-lab]${NC} $*"; }
err()  { echo -e "${RED}[data-lab] ERROR:${NC} $*"; exit 1; }

# ------------------------------------------------------------
# banner — prints the welcome screen shown at script start.
# ------------------------------------------------------------
banner() {
  echo ""
  echo -e "${BOLD}╔══════════════════════════════════════════════════╗${NC}"
  echo -e "${BOLD}║              Data Lab Installer                  ║${NC}"
  echo -e "${BOLD}╚══════════════════════════════════════════════════╝${NC}"
  echo ""
  echo "This script will install a full analytics engineering stack:"
  echo "  • Docker Engine (if not already installed)"
  echo "  • Airflow + Meltano + dbt + Superset + dbt Docs"
  echo "  • CloudBeaver + Homepage + Dockhand + PostgreSQL"
  echo "  • Verisim Grocery (mock data generator)"
  echo ""
  echo "Install directory: ${INSTALL_DIR}"
  echo "Estimated time: 5-15 minutes depending on internet speed"
  echo ""
}

# ------------------------------------------------------------
# install_docker — full Docker Engine install for Debian/Ubuntu.
# Uses the official Docker apt repository rather than the distro
# package, which may be outdated.  Requires root.
# ------------------------------------------------------------
install_docker() {
  log "Installing Docker Engine..."

  # Install the packages needed to add a signed apt repository over HTTPS.
  apt-get update -qq
  apt-get install -y -qq ca-certificates curl gnupg lsb-release

  # Create the directory that holds trusted apt signing keys, then import
  # Docker's GPG key so apt can verify downloaded packages are genuine.
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL "https://download.docker.com/linux/${ID:-debian}/gpg" \
    | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  chmod a+r /etc/apt/keyrings/docker.gpg

  # Add the Docker stable channel to apt's sources.  ${ID} comes from
  # sourcing /etc/os-release earlier (debian or ubuntu).  $(lsb_release -cs)
  # returns the distro codename (e.g. bookworm, jammy).
  echo \
    "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
    https://download.docker.com/linux/${ID:-debian} \
    $(lsb_release -cs) stable" \
    > /etc/apt/sources.list.d/docker.list
  apt-get update -qq

  # Install the Docker Engine, CLI client, containerd runtime, and the
  # Compose plugin (enables `docker compose` sub-command).
  apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-compose-plugin

  # Enable the Docker daemon to start on boot and start it right now.
  systemctl enable docker --now

  # Add the calling user to the docker group so they can run docker commands
  # without sudo.  SUDO_USER is set when the script was invoked via sudo;
  # if not set, fall back to $USER.  The `|| true` prevents a failure if the
  # user is already in the group.
  usermod -aG docker "${SUDO_USER:-$USER}" || true
  log "Docker installed."
}

# ------------------------------------------------------------
# Secret generators — each produces a single-line random value.
# ------------------------------------------------------------

# Fernet key: used by Airflow to encrypt connection passwords and variables
# stored in its database.  Must be URL-safe base64-encoded 32 random bytes —
# identical to what cryptography.fernet.Fernet.generate_key() produces, but
# uses only Python stdlib so no pip install is required.
generate_fernet_key() {
  python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
}

# Shared secret: used as both the Airflow webserver secret key and the
# Superset SECRET_KEY, both of which sign session cookies and CSRF tokens.
generate_secret() {
  openssl rand -base64 42 | tr -d '\n'
}

# Dockhand encryption key: Dockhand uses this to encrypt stored Docker API
# credentials at rest.  Must be exactly 32 bytes before base64 encoding.
generate_encryption_key() {
  openssl rand -base64 32 | tr -d '\n'
}

# CloudBeaver console login (t_29683062).  Keep generate_cb_admin_name() and
# generate_cb_admin_password() in step with the same-named functions in
# generate-secrets.sh -- this file has its own copies of every generator rather
# than sourcing that script, and the two drifting is how a sentinel ends up
# unfilled on one install path and filled on the other.
#
# The password is 24 chars built to satisfy CloudBeaver's own policy (minLength
# 8, mixed case, one digit) ON EVERY DRAW, not probabilistically: a plain
# 24-char base64 draw contains a digit only ~98% of the time, so roughly 1 fresh
# clone in 50 would ship a password the service refuses at first login. One char
# is drawn from each of lower/upper/digit/'+', the rest from the union, then
# shuffled. See the longer note in generate-secrets.sh.
generate_cb_admin_name() {
  printf 'admin'
}

generate_cb_admin_password() {
  python3 - <<'PY'
import secrets, string
groups = (string.ascii_lowercase, string.ascii_uppercase, string.digits, "+")
alphabet = "".join(groups)
pw = [secrets.choice(g) for g in groups]
pw += [secrets.choice(alphabet) for _ in range(20)]
secrets.SystemRandom().shuffle(pw)
print("".join(pw))
PY
}

# Universal console password (261220): 32 chars from the safe alphanumeric
# alphabet, guaranteed one lower/upper/digit — satisfies CloudBeaver's policy
# and survives URLs/YAML/shell/SQL. Keep in step with generate-secrets.sh.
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

# EDW superuser password and MinIO root credentials (t_521f96b2, ported from
# generate-secrets.sh).
#
# generate_password is 32 chars from [A-Za-z0-9_-] rather than base64, and the
# charset is the whole point: these values do not stop at .env files.
# POSTGRES_PASSWORD is interpolated by Compose into
# postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@…, read by dbt's
# profiles.yml through env_var(), and pasted into a Superset set-database-uri
# URI. base64 emits '=' padding and '+'/'/', which are legal in that URL but a
# nuisance for every layer that quotes it. Keep identical to the same-named
# function in generate-secrets.sh — the two drifting is how one install path
# generates on one rule and the other on another.
generate_password() {
  openssl rand -base64 48 | tr -dc 'A-Za-z0-9_-' | head -c 32
  printf '\n'
}

# MinIO root USER (not a password): 20 chars, same safe charset. MinIO requires
# at least 3 characters for the access key and 8 for the secret key.
generate_s3_access_key() {
  openssl rand -base64 24 | tr -dc 'A-Za-z0-9_-' | head -c 20
  printf '\n'
}

# MinIO's documented minimum for MINIO_ROOT_PASSWORD. Below this MinIO REFUSES
# TO START, which is why the published default was 'adminadmin' rather than
# 'admin' — reproducing that trap would leave a fresh host whose MinIO cannot
# boot at all.
MINIO_MIN_SECRET_LEN=8

# ------------------------------------------------------------
# is_shipped_default VALUE
#
# Returns 0 (true) if VALUE is still a shipped default from global.env — empty,
# a GENERATE_ME_*/YOUR_* placeholder, one of the two key-shaped defaults
# (AIRFLOW_FERNET_KEY, ENCRYPTION_KEY), or one of the concrete credentials this
# tree published for the EDW and MinIO (t_521f96b2: postgres / admin /
# adminadmin).
#
# Keep in step with generate-secrets.sh::is_missing() + is_shipped_default_key()
# + is_shipped_credential(): both scripts decide "is this value still the
# tree's, or this host's" and they must answer the same way (t_35b04ad9,
# t_521f96b2). The plaintext list below is generate-secrets.sh's
# is_shipped_credential() verbatim — a host seeded before t_521f96b2 holds those
# concrete values in its own site-local global.env, and a sentinel scheme alone
# would read them as that host's real credential and keep them.
#
# The list is EXACT rather than a pattern, so a legitimate `postgres` username
# or database name is never mistaken for a default. It is only ever consulted
# for a value that is about to be replaced by the same generator that produced
# the published one, which is what keeps a real per-host value from matching:
# 'admin' is a published default *for S3_ACCESS_KEY*, so a re-run rewrites the
# same byte sequence there — never a new credential.
#
# Note the one benign overlap: CB_ADMIN_NAME's generated value is literally
# `admin` (generate_cb_admin_name). A re-run therefore classifies it as a
# shipped default and rewrites the identical string — a no-op on disk, not a
# rotation. Nothing about CloudBeaver's console login depends on the answer.
# ------------------------------------------------------------
is_shipped_default() {
  local val="$1" decoded
  [ -z "$val" ] && return 0
  case "$val" in GENERATE_ME_*|YOUR_*) return 0 ;; esac
  # The concrete credentials t_521f96b2 rotated out of the published tree.
  case "$val" in postgres|admin|adminadmin) return 0 ;; esac
  decoded="$(printf '%s' "$val" | tr '_-' '/+' | base64 -d 2>/dev/null)" || return 1
  case "$decoded" in data-lab-shipped-default-key-*) return 0 ;; esac
  return 1
}

# ------------------------------------------------------------
# patch_global_secret KEY VALUE
#
# Writes VALUE into global.env for KEY — but only while global.env still holds
# a shipped default there.  global.env is what global-env-sync.py pushes into
# every service .env, so a secret left at its shipped default in global.env
# OVERWRITES the per-host value fill_env just generated: that is how the five
# published defaults of b18088e came to be live on every host (t_35b04ad9).
#
# On a re-run against a live instance global.env already carries that host's
# real values, and they must survive: this script promises not to overwrite
# existing .env files, and rotating a live instance's secrets behind its back —
# or handing Dockhand a new at-rest key, which makes its stored credentials
# unreadable — would break the same promise.  Anchored on the whole line, so the
# shipped-default comments above each key survive.
# ------------------------------------------------------------
patch_global_secret() {
  local key="$1" value="$2" current
  current="$(sed -n "s|^${key}=||p" global.env | head -1 | sed 's/[[:space:]]*#.*$//')"
  if is_shipped_default "$current"; then
    sed -i "s|^${key}=.*|${key}=${value}|" global.env
    log "Set ${key} in global.env (replaced a shipped default)"
  else
    log "Kept ${key} in global.env (already per-host)"
  fi
}

# ------------------------------------------------------------
# patch_global_secret_if_missing KEY VALUE
#
# Writes VALUE into global.env for KEY only while the key is ABSENT or still a
# placeholder (empty / GENERATE_ME_* / YOUR_*). A CONCRETE value — including a
# published default such as `admin` — is never replaced.
#
# Why this exists beside patch_global_secret (t_8bfb10c8): the three console /
# source passwords it is used for are applied ONCE by their service. Airflow's
# www user and Superset's admin row live in their metadata DBs, and the verisim
# role lives in its data directory, so rewriting global.env on a host that is
# already running does not rotate the credential — it desynchronises the file
# from the service (superset/setup.py then 401s on the next superset-setup run,
# and a restarted verisim cannot open its own database). A fresh install finds
# sentinels here, which this replaces. A live host finds its concrete value
# (possibly still the published default), which this leaves alone;
# generate-secrets.sh records the deliberate rotation instead.
# ------------------------------------------------------------
patch_global_secret_if_missing() {
  local key="$1" value="$2" current
  current="$(sed -n "s|^${key}=||p" global.env | head -1 | sed 's/[[:space:]]*#.*$//')"
  case "$current" in
    ""|GENERATE_ME_*|YOUR_*)
      if grep -q "^${key}=" global.env; then
        sed -i "s|^${key}=.*|${key}=${value}|" global.env
      else
        printf '%s=%s\n' "${key}" "${value}" >> global.env
      fi
      log "Set ${key} in global.env"
      ;;
    *)
      log "Kept ${key} in global.env (already per-host)"
      ;;
  esac
}

# ------------------------------------------------------------
# fill_env EXAMPLE TARGET IP TZ INSTALL_DIR
#           FERNET_KEY SHARED_SECRET ENC_KEY CONF_DIR
#
# Generates a .env file from a .env.example template by substituting
# every placeholder token with its real value using sed.
#
# Placeholder tokens used in templates:
#   YOUR_SERVER_IP          → detected LAN IP of this machine
#   YOUR_HOSTNAME           → short hostname of this machine (for HOMEPAGE_ALLOWED_HOSTNAMES)
#   YOUR_TIMEZONE           → system timezone (e.g. America/New_York)
#   YOUR_INSTALL_DIR        → path where the repo was cloned
#   YOUR_CONF_DIR           → path where runtime config/data is stored
#   YOUR_INTERNAL_REGISTRY  → registry host that USED to hold the minio/mc digests
#                             (261004, t_868ff102). Since 261209 the objectstore
#                             stack (RustFS, t_2c9dfdd8) pins PUBLIC digests and no
#                             compose file interpolates ${MINIO_REGISTRY}, so this
#                             substitution and the prompt below are inert on a
#                             current tree — they are the leftover MinIO registry
#                             apparatus, removed by a follow-up card.
#   GENERATE_ME_FERNET_KEY  → Airflow Fernet key
#   GENERATE_ME_SECRET      → shared session signing key
#   GENERATE_ME_ENCRYPTION_KEY → Dockhand encryption key
#   YOUR_AIRFLOW_ADMIN_PASSWORD  → Airflow www user password (t_8bfb10c8)
#   YOUR_SUPERSET_ADMIN_PASSWORD → Superset admin password (t_8bfb10c8)
#   YOUR_VERISIM_PASSWORD        → verisim source DB password (t_8bfb10c8)
#
# The three console/source passwords get their own tokens rather than reusing
# GENERATE_ME_SECRET: that token is substituted with ONE value (the shared
# session signing key), and making an admin password equal to a signing key is a
# single leak away from a login.
#
# 261001: the DOCKER_GID / DETECT_ME_DOCKER_GID token was removed (audit C3,
# t_e059c85d). It existed only so an airflow container could open the docker
# socket it used to mount; that mount and its group_add are gone (see
# docs/accepted-docker-sockets.md). Nothing substitutes this token any more, so
# leaving the parameter in place would just be a silently-dead argument.
# ------------------------------------------------------------
fill_env() {
  local example="$1" target="$2"
  local ip="$3" tz="$4" install_dir="$5"
  local fernet_key="$6" shared_secret="$7" enc_key="$8" conf_dir="${9}"
  local af_admin_pw="${10}" superset_admin_pw="${11}" verisim_pw="${12}"
  local host_short registry="${INTERNAL_REGISTRY:-}"
  host_short="$(hostname -s 2>/dev/null)" || host_short="localhost"

  # The registry is asked for, not detected: it is the estate's own registry and no
  # probe of this machine can discover it.
  #
  # A supplied host REPLACES the committed `registry.invalid` sentinel: global.env
  # ships the sentinel (it must not carry a real host into the public mirror), and
  # this is what turns it back into a real value on the slot. It has to be a
  # SUBSTITUTION in the pipeline below rather than a `sed -i` on $target before it:
  # $target is the OUTPUT of that pipeline, so editing it first would write the
  # substituted content and then immediately overwrite it with the template. An
  # empty answer leaves the sentinel, which cannot resolve — a loud failure on a
  # fresh slot, and never a silent wrong registry.
  #
  # Matched on the value, not a placeholder token, because the sentinel is also
  # what a hand-edited global.env and a plain global-env-sync carry.
  local reg_re='s|^MINIO_REGISTRY=registry\.invalid.*|MINIO_REGISTRY=registry.invalid|'
  [[ -n "$registry" ]] && reg_re="s|^MINIO_REGISTRY=registry\\.invalid.*|MINIO_REGISTRY=${registry}|"
  sed \
    -e "s|YOUR_SERVER_IP|${ip}|g" \
    -e "s|YOUR_TIMEZONE|${tz}|g" \
    -e "s|YOUR_HOSTNAME|${host_short}|g" \
    -e "s|YOUR_INSTALL_DIR|${install_dir}|g" \
    -e "s|YOUR_CONF_DIR|${conf_dir}|g" \
    -e "s|YOUR_INTERNAL_REGISTRY|${registry}|g" \
    -e "${reg_re}g" \
    -e "s|GENERATE_ME_FERNET_KEY|${fernet_key}|g" \
    -e "s|GENERATE_ME_SECRET|${shared_secret}|g" \
    -e "s|GENERATE_ME_ENCRYPTION_KEY|${enc_key}|g" \
    -e "s|YOUR_AIRFLOW_ADMIN_PASSWORD|${af_admin_pw}|g" \
    -e "s|YOUR_SUPERSET_ADMIN_PASSWORD|${superset_admin_pw}|g" \
    -e "s|YOUR_VERISIM_PASSWORD|${verisim_pw}|g" \
    "$example" > "$target"
}

# ------------------------------------------------------------
# adopt_stacks — waits for Dockhand then bulk-adopts all stacks via adopt.py.
# Non-fatal: prints a warning and continues if Dockhand doesn't come up.
# ------------------------------------------------------------
adopt_stacks() {
  log "Waiting for Dockhand to become ready..."
  local max=60 i=0
  until curl -sf http://localhost:3000 -o /dev/null 2>/dev/null; do
    sleep 3; i=$((i+3))
    if [[ $i -ge $max ]]; then
      warn "Dockhand not ready after ${max}s — run 'bash setup.sh' manually to adopt stacks."
      return 0
    fi
  done
  log "Dockhand is up — adopting stacks..."
  STACKS="${INSTALL_DIR}" python3 "${INSTALL_DIR}/dockhand/adopt.py" \
    --username admin --password admin \
    && log "All stacks adopted into Dockhand." \
    || warn "Stack adoption failed — run 'bash setup.sh' manually."
}

# ------------------------------------------------------------
# wait_for_superset — polls Superset's /health endpoint (returns plain "OK")
# every 10 seconds until HTTP 200 is returned.  superset init typically takes
# 10-15 minutes on first run; this is called from a background job so
# install.sh can exit immediately and not block the user.
# Times out after 1800 seconds (30 min) and returns non-zero on failure.
# ------------------------------------------------------------
wait_for_superset() {
  log "Waiting for Superset to become healthy (superset init takes ~10-15 min on first run)..."
  local max=1800 i=0
  while ! curl -sf http://localhost:8088/health -o /dev/null 2>/dev/null; do
    sleep 10; i=$((i+10))
    [[ $i -ge $max ]] && { warn "Superset not ready after ${max}s — seed the dashboards manually."; return 1; }
    [[ $((i % 60)) -eq 0 ]] && log "Still waiting for Superset... (${i}s elapsed)"
  done
  log "Superset is healthy."
}

# ------------------------------------------------------------
# Superset dashboards — ONE provisioning path (t_0f626849).
#
# There used to be two writers for the same dashboards: the scripted seed
# (setup.py -> create_grocery_ops_dashboard.py -> create_missing_dashboards.py ->
# create_data_quality_dashboard.py, chained by the superset-setup service) AND a
# hand-exported `superset/dashboards/verisim_grocery_dashboards.zip` that
# install.sh imported with overwrite=true. Two writers over one set of dashboards
# is the whole defect this replaces, and it had already cost real bugs:
#
#   * the bundle shipped `query_context: null` on every chart, and because the
#     importer leaves an existing chart untouched, re-importing could NOT heal
#     them — 18 charts failed the acceptance gate forever
#     (e2e-testing/full-cycle.sh phase 8, dev 2026-09-21);
#   * a chart converges by uuid but a DASHBOARD converges by slug, so the two
#     writers created duplicate rows and overwrote each other's links, giving
#     "8 good tiles + 8 'no chart definition' tiles" on one page;
#   * install.sh needed reconcile_dashboard_links() and prune_superseded_charts()
#     purely to repair the collisions the import created. Measured on CT107 with
#     no import in play, dashboard_slices == position_json on all 11 dashboards
#     with 0 unlinked slices — so that machinery had no other job and retired
#     with the zip.
#
# The scripted seed is the only writer now, and it is the fallback a wiped
# instance renders from: it needs no exported artifact, so `wipe + reseed`
# reproduces every dashboard. What this block does:
#
#   1. wait (bounded) for the marts, DEFERRING loudly with the re-run command —
#      seeding before the first `transform` lands datasets with no table behind
#      them, and a chart on those renders an empty tile while answering 200;
#   2. run superset-setup, which is idempotent (each chart is PUT over the
#      existing row scoped to its own dataset, never re-POSTed);
#   3. run the registry coverage gate — every mart reporting/registry.yml promises
#      for a dashboard must back a chart ON that dashboard;
#   4. run the metaschema assertions (datasource_id, query_context, dataset
#      column freshness, and the dashboard count).
#
# Deferred is not a failure. A seed that ran and left Superset incomplete is,
# and it is the exit status of `--dashboards-only` (DASH_STRICT=0 downgrades it).
# ------------------------------------------------------------
SUP_URL="${SUP_URL:-http://localhost:8088}"
SUP_META_DB="${SUP_META_DB:-superset}"   # Superset's own meta DB, in the postgres container
EDW_DB="${EDW_DB:-grocery}"              # the DB holding the mart schema
MART_MIN="${MART_MIN:-42}"               # the gate's bar: 42 mart relations (full-cycle.sh 8b)
DASH_MIN="${DASH_MIN:-11}"               # the gate's bar: 11+ dashboards
DASH_WAIT="${DASH_WAIT:-120}"            # seconds to wait for the first transform
SEED_WAIT="${SEED_WAIT:-900}"            # seconds to wait for superset-setup to finish
DASH_STRICT="${DASH_STRICT:-1}"          # 1 = an incomplete seed fails the re-run

# ------------------------------------------------------------
# psql_q DB SQL -> rows, unaligned, no trailing blanks (empty on any failure).
# Reads Superset's own meta DB and the EDW through the running postgres
# container; every failure is an empty answer, never a set -e abort.
# ------------------------------------------------------------
psql_q() {
  { docker exec postgres psql -U postgres -d "$1" -tAc "$2" 2>/dev/null || true; } | sed 's/[[:space:]]*$//'
}

# ------------------------------------------------------------
# needed_mart_tables — every mart the seed has ALREADY registered a dataset for,
# taken from Superset's own meta DB.
#
# This used to read the bundled zips (there is no zip now: see
# superset_dashboards). On a slot that has seeded before, the seed's own dataset
# list is the finest-grained contract available, so the wait is for exactly the
# tables the seed builds charts on.
#
# A FRESH instance has no datasets yet, so this is empty there — which is why
# wait_for_marts falls back to $MART_MIN rather than treating "nothing to
# compare" as "nothing to wait for". Returning 0 on an empty list would seed
# before the first transform and land charts with no table behind them.
# ------------------------------------------------------------
SEED_DATASETS_SQL='select distinct table_name from tables where schema = $$mart$$'

needed_mart_tables() {
  psql_q "$SUP_META_DB" "$SEED_DATASETS_SQL" | sort -u
}

missing_of() {    # NEEDLES HAYSTACK -> the needles absent from haystack
  printf '%s\n' "$1" | grep -Fxv -f <(printf '%s\n' "$2") || true
}

# ------------------------------------------------------------
# wait_for_marts — 0 = the first transform has landed, 1 = it has not (and
# says what is missing). `information_schema.tables where table_schema='mart'`
# is the cheap probe: dbt materialises all 42 mart models as tables, so the
# count climbs as the CTAS statements land. Bounded by DASH_WAIT.
#
# BOTH conditions must hold: the count reaches $MART_MIN (always checked, and
# the only check on a fresh instance) AND every already-registered dataset
# resolves (checked when the meta DB has seeded before).
# ------------------------------------------------------------
wait_for_marts() {
  local waited=0 n=0 have="" missing="" needed
  needed="$(needed_mart_tables)"
  while :; do
    have="$(psql_q "$EDW_DB" "select table_name from information_schema.tables where table_schema='mart'")"
    n="$(printf '%s\n' "$have" | grep -c . || true)"
    missing=""
    if [[ -n "$needed" ]]; then
      missing="$(missing_of "$(printf '%s\n' "$needed" | cut -d. -f2)" "$have")"
    fi
    if [[ -z "$missing" && "${n:-0}" -ge "$MART_MIN" ]]; then
      log "marts ready: $n tables in mart${needed:+, every seeded dataset resolves}"
      return 0
    fi
    if [[ "$waited" -ge "$DASH_WAIT" ]]; then
      if [[ -n "$missing" ]]; then
        warn "marts still missing after ${waited}s: $(printf '%s' "$missing" | tr '\n' ' ')"
      fi
      warn "mart tables: ${n:-0} (need >= $MART_MIN) — the first transform has not finished"
      return 1
    fi
    if [[ $((waited % 60)) -eq 0 ]]; then
      log "waiting for the first transform: ${n:-0} marts, ${waited}s/${DASH_WAIT}s${missing:+, missing: $(printf '%s' "$missing" | tr '\n' ' ')}"
    fi
    sleep 20; waited=$((waited + 20))
  done
}

# ------------------------------------------------------------
# verify_registry_coverage — every mart reporting/registry.yml promises for a
# dashboard must back a chart ON that dashboard.
#
# Counting dashboards cannot see this: 12 dashboards can all exist while one
# declares five marts and reads three. The registry is the only place that
# states what each dashboard must show, and until this gate nothing read it, so
# an entry could be appended and never checked (t_0f626849).
#
# It runs inside the superset container: the gate needs PyYAML to read the
# registry and psycopg2 to reach the DBs, and the image ships both while a
# workstation python usually ships neither. A failure to RUN is reported as a
# failure — a gate that cannot check must not read as a gate that passed.
# ------------------------------------------------------------
verify_registry_coverage() {
  local script="${INSTALL_DIR}/superset/verify_registry_coverage.py"
  local helper="${INSTALL_DIR}/superset/_superset_registry.py"
  if [[ ! -f "$script" || ! -f "$helper" ]]; then
    warn "superset/verify_registry_coverage.py (or _superset_registry.py) is missing —"
    warn "  the registry<->dashboard check did NOT run; re-run from a complete"
    warn "  checkout of ${INSTALL_DIR}"
    return 1
  fi
  local out rc
  out="$(docker exec superset python3 /app/superset_home/verify_registry_coverage.py 2>&1)" \
    && rc=0 || rc=$?
  printf '%s\n' "$out" | sed 's/^/        /'
  return $rc
}

# ------------------------------------------------------------
verify_superset() { # 0 = the metaschema passes the gate's own dashboard assertions
  local n_dash n_charts n_null_ds n_null_qc per dead bad=0
  n_dash="$(psql_q "$SUP_META_DB" 'select count(*) from dashboards')"
  n_charts="$(psql_q "$SUP_META_DB" 'select count(*) from slices')"
  n_null_ds="$(psql_q "$SUP_META_DB" 'select count(*) from slices where datasource_id is null')"
  n_null_qc="$(psql_q "$SUP_META_DB" 'select count(*) from slices where query_context is null')"
  per="$(psql_q "$SUP_META_DB" "select string_agg(t, '  ' order by t) from (select d.id || '=' || count(*) || ' ' || d.dashboard_title as t from dashboard_slices ds join dashboards d on d.id = ds.dashboard_id group by d.id, d.dashboard_title) s")"

  log "superset meta: ${n_dash:-0} dashboards, ${n_charts:-0} charts"
  echo "        per dashboard: ${per:-none}"

  if [[ "${n_dash:-0}" -lt "$DASH_MIN" ]]; then
    warn "dashboards: ${n_dash:-0} (< $DASH_MIN) — the scripted seed (superset/setup.py + create_*)"
    warn "  has not run since the marts appeared; re-run it:"
    warn "    docker compose -f superset/compose.yaml up -d --force-recreate superset-setup"
    warn "  or let the installer decide when to run it:"
    warn "    bash ${INSTALL_DIR}/install.sh --dashboards-only"
    bad=1
  else
    log "dashboards: ${n_dash:-0} (>= $DASH_MIN)"
  fi
  if [[ "${n_null_ds:-0}" -eq 0 ]]; then
    log "every chart has a datasource_id"
  else
    warn "$n_null_ds charts have no datasource_id — they cannot render"
    bad=1
  fi
  if [[ "${n_null_qc:-0}" -eq 0 ]]; then
    log "every chart has a query_context"
  else
    dead="$(psql_q "$SUP_META_DB" "select string_agg(t, ', ') from (select slice_name as t from slices where query_context is null order by slice_name limit 8) s")"
    warn "$n_null_qc charts have no query_context — those tiles fail with"
    warn "  'Chart has no query context saved. Please save the chart again.'"
    warn "  first 8: ${dead:-?}"
    bad=1
  fi

  # A dataset's column list is a snapshot taken at registration, and the marts are
  # CTAS-built on every dbt run — so a mart that gained or renamed a column leaves
  # its dataset stale, and charts on it 400 in the BROWSER while datasource_id,
  # query_context and every API call above still look perfect.
  local md_out md_rc md_script="${INSTALL_DIR}/superset/verify_dataset_metadata.sh"
  if [[ -f "$md_script" ]]; then
    if md_out="$(bash "$md_script" 2>&1)"; then md_rc=0; else md_rc=$?; fi
    printf '%s\n' "$md_out" | sed 's/^/        /'
    if [[ "$md_rc" -eq 0 ]]; then
      log "dataset column metadata matches the EDW"
    else
      warn "dataset column metadata is STALE (gate exit $md_rc) — those tiles render"
      warn "  'Unexpected error' in the browser while their API answers 200. Heal with:"
      warn "    docker compose -f superset/compose.yaml up -d --force-recreate superset-setup"
      bad=1
    fi
  else
    warn "superset/verify_dataset_metadata.sh is missing — the stale-dataset check"
    warn "  did NOT run; re-run from a complete checkout of ${INSTALL_DIR}"
    bad=1
  fi
  return $bad
}

# ------------------------------------------------------------
# superset_dashboards — 0 = seeded and complete, or legitimately deferred;
# 1 = the seed ran and left Superset incomplete.
# ------------------------------------------------------------
superset_dashboards() {
  local rc=0
  if ! command -v docker >/dev/null 2>&1; then
    warn "docker missing — cannot reach Superset"
    return 1
  fi
  if ! docker inspect -f '{{.State.Running}}' postgres 2>/dev/null | grep -q true; then
    warn "postgres is not running — dashboards NOT seeded; re-run:"
    warn "  bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi
  if ! curl -sf --max-time 5 "$SUP_URL/health" -o /dev/null 2>/dev/null; then
    warn "Superset not healthy at $SUP_URL — dashboards NOT seeded; re-run:"
    warn "  bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi
  # The marts must exist before ANY chart is created against them: a dataset with
  # no table behind it still registers, still answers 200, and still renders an
  # empty tile. This used to gate the zip import; now it gates the seed, which is
  # the only thing that creates dashboards.
  if ! wait_for_marts; then
    warn "deferred: seeding now would ship charts whose datasets have no tables behind them"
    warn "  re-run once the first transform has landed, on this host:"
    warn "    bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi

  # ONE provisioning path (t_0f626849). The scripted seed — setup.py ->
  # create_grocery_ops_dashboard.py -> create_missing_dashboards.py ->
  # create_data_quality_dashboard.py, all chained by the superset-setup service
  # — builds every dashboard from version-controlled source. There is no second
  # writer and no exported bundle to drift from it.
  #
  # Re-running superset-setup is the whole "provision" step. It is idempotent by
  # construction: each chart is looked up by name scoped to its own dataset and
  # PUT over the existing row, so a second run repairs rather than duplicates.
  local compose="${INSTALL_DIR}/superset/compose.yaml"
  if [[ ! -f "$compose" ]]; then
    warn "superset/compose.yaml not found at $compose — cannot run the seed"
    return 1
  fi
  log "running the scripted seed (superset-setup): every dashboard is built from source"
  if ! docker compose -f "$compose" up -d --force-recreate superset-setup >/dev/null 2>&1; then
    warn "could not start superset-setup — dashboards NOT seeded"
    return 1
  fi
  # The service exits when it is done; compose up -d returns immediately, so
  # waiting here is what makes the verdict below mean "the seed has finished".
  local waited=0 rc_seed=0 state
  while :; do
    state="$(docker inspect superset-setup --format '{{.State.Status}}' 2>/dev/null || echo gone)"
    if [[ "$state" == "exited" ]]; then
      rc_seed="$(docker inspect superset-setup --format '{{.State.ExitCode}}' 2>/dev/null || echo 1)"
      break
    fi
    if [[ "$state" == "running" && "$waited" -ge "$SEED_WAIT" ]]; then
      warn "the seed is still running after ${waited}s — not waiting longer"
      rc_seed=1
      break
    fi
    [[ "$state" == "running" ]] || break
    sleep 10; waited=$((waited + 10))
  done
  if [[ "${rc_seed:-1}" != "0" ]]; then
    warn "the scripted seed did not complete cleanly (state=${state:-?}, exit=${rc_seed:-?})"
    docker logs superset-setup 2>&1 | grep -E "✗" | sort | uniq -c | sort -rn | head -10 || true
    rc=1
  else
    log "scripted seed complete"
  fi

  # The gate that makes the registry mean something: every mart the reporting
  # registry promises for a dashboard must back a chart ON that dashboard. This
  # is what fails when a domain appends a mart and never builds the chart.
  verify_registry_coverage || rc=1

  verify_superset || rc=1
  return $rc
}

# ------------------------------------------------------------
# print_services IP — prints the final service table with URLs and
# default credentials once the stack is fully up.
# ------------------------------------------------------------
print_services() {
  local ip="$1"
  echo ""
  echo -e "${BOLD}${GREEN}Data Lab is running!${NC}"
  echo ""
  printf "%-20s %-38s %-20s\n" "SERVICE" "URL" "CREDENTIALS"
  printf "%-20s %-38s %-20s\n" "-------" "---" "-----------"
  printf "%-20s %-38s %-20s\n" "Homepage"       "http://${ip}:80"         "no auth"
  printf "%-20s %-38s %-20s\n" "Airflow"        "http://${ip}:8080"       "admin / generated: global.env"
  printf "%-20s %-38s %-20s\n" "Superset"       "http://${ip}:8088"       "admin / generated: global.env"
  printf "%-20s %-38s %-20s\n" "CloudBeaver"    "http://${ip}:8978"       "set on first login"
  printf "%-20s %-38s %-20s\n" "dbt Docs"       "http://${ip}:8082"       "no auth"
  printf "%-20s %-38s %-20s\n" "Dockhand"       "127.0.0.1:3000 on the slot" "none (auth off); ssh -L"
  printf "%-20s %-38s %-20s\n" "Verisim UI"     "http://${ip}:8501"       "no auth"
  printf "%-20s %-38s %-20s\n" "Verisim API"    "http://${ip}:8010/docs"  "no auth"
  # Not "postgres / postgres" any more: this installer generates the EDW
  # superuser password and writes it into global.env (t_521f96b2). Printing the
  # value here would put a live credential in the operator's scrollback, so name
  # where it lives instead — the table's other rows still show their defaults.
  printf "%-20s %-38s %-20s\n" "PostgreSQL EDW" "${ip}:5432/edw"          "postgres / generated: global.env"
  printf "%-20s %-38s %-20s\n" "Verisim DB"     "${ip}:5499/grocery"      "verisim / generated: global.env"
  echo ""
  echo "Next steps:"
  echo "  1. Trigger the first Airflow DAG: Airflow UI → DAGs → grocery_pipeline → ▶"
  echo "  2. After the DAG completes, check Superset dashboards for data"
  echo "  3. The dashboard seed defers until the marts exist (it is"
  echo "     skipped while the mart schema is empty). Once the DAG has run:"
  echo "       bash ${INSTALL_DIR}/install.sh --dashboards-only"
  echo ""
}

# ============================================================
# main — orchestrates the full install sequence.
# ============================================================
main() {
  # --- TTY reconnect -------------------------------------------------------
  # When invoked as `curl ... | bash`, stdin is the pipe, not the terminal.
  # Try to reconnect stdin to /dev/tty so interactive prompts work.
  # The `|| true` prevents set -e from aborting if /dev/tty is inaccessible
  # (e.g. SSH session without PTY allocation, or a container with no tty).
  [[ -t 0 ]] || exec </dev/tty 2>/dev/null || true

  banner
  if [[ "$AUTO_YES" == "true" ]]; then
    log "Running in non-interactive mode (-y)."
  else
    echo -e "${BOLD}Press ENTER to continue or Ctrl+C to cancel...${NC}"
    read -r
  fi

  # --- OS check ------------------------------------------------------------
  # Source /etc/os-release to populate distro variables ($ID, $VERSION_ID,
  # etc.).  Only Debian and Ubuntu are officially supported; other distros
  # may work but have not been tested and are not guaranteed.
  if [[ -f /etc/os-release ]]; then
    . /etc/os-release
    if [[ "$ID" != "debian" && "$ID" != "ubuntu" ]]; then
      warn "This installer targets Debian/Ubuntu. Detected: $ID"
      if [[ "$AUTO_YES" == "true" ]]; then
        warn "Non-interactive mode: continuing anyway."
      else
        echo "Continue anyway? (y/N)"; read -r ans
        [[ "$ans" =~ ^[Yy]$ ]] || exit 1
      fi
    fi
  fi

  # --- Docker check --------------------------------------------------------
  # If `docker` is not on PATH, attempt to install it via install_docker().
  # That function requires root, so we bail early with a helpful message if
  # the script is not running as root.
  if ! command -v docker &>/dev/null; then
    [[ "$EUID" -ne 0 ]] && err "Docker not found. Run with sudo to install Docker."
    install_docker
  else
    log "Docker found: $(docker --version)"
  fi

  # --- Clone repo ----------------------------------------------------------
  # Clone the data-lab repo to INSTALL_DIR (/opt/data-lab).  If /opt is not
  # writable (running without root), fall back to FALLBACK_DIR (~/data-lab).
  # Safe to re-run: the clone is skipped if the directory already contains
  # a git repo (identified by the presence of a .git subdirectory).
  if [[ -d "${INSTALL_DIR}/.git" ]]; then
    log "Repo already cloned at ${INSTALL_DIR} — skipping clone."
  else
    ACTUAL_DIR="${INSTALL_DIR}"
    if [[ ! -w "$(dirname "${INSTALL_DIR}")" ]]; then
      warn "/opt not writable — installing to ${FALLBACK_DIR}"
      ACTUAL_DIR="${FALLBACK_DIR}"
    fi
    log "Cloning data-lab to ${ACTUAL_DIR}..."
    git clone "$REPO_URL" "$ACTUAL_DIR"
    INSTALL_DIR="$ACTUAL_DIR"
  fi

  # Change into the repo directory so all relative paths resolve correctly
  # for the rest of the script.
  cd "$INSTALL_DIR"

  # --- Detect environment --------------------------------------------------
  # IP:         outbound source address — used in service URLs and .env files.
  #             Determined by asking the kernel which local address would be
  #             used to reach 1.1.1.1 (no packet is actually sent).
  # TZ_VAL:     system timezone from /etc/timezone, propagated to containers.
  # DOCKER_GID: numeric GID of the docker group.  Containers that mount
  #             /var/run/docker.sock need to run as this GID to access it.
  #             261001: no container mounts the docker socket for airflow any
  #             more (audit C3, t_e059c85d), so this is detected only to keep the
  #             installer honest about the host, not to write a .env key. The
  #             `docker_gid` argument of fill_env() was removed with the mount.
  # CONF_DIR:   runtime data directory — inside the repo dir (repo/_conf)
  #             (e.g. repo at /opt/data-lab → conf at /opt/data-lab/_conf).
  IP=$(ip route get 1.1.1.1 2>/dev/null | awk '{print $7; exit}') || IP="127.0.0.1"
  TZ_VAL=$(cat /etc/timezone 2>/dev/null | head -1) || TZ_VAL="America/New_York"
  DOCKER_GID=$(getent group docker | cut -d: -f3) || DOCKER_GID="999"
  CONF_DIR="$INSTALL_DIR/_conf"
  log "Detected IP: ${IP}, Timezone: ${TZ_VAL}, Docker GID: ${DOCKER_GID}"

  # --- Generate secrets ----------------------------------------------------
  # Every secret a fresh install has to generate, listed so the block's scope is
  # explicit rather than counted — a number here went stale the moment the EDW
  # and MinIO credentials were added (t_5377b572 review).
  #   FERNET_KEY:    Airflow encrypts stored connection passwords with this.
  #   SHARED_SECRET: Airflow and Superset both use this to sign session cookies.
  #   DOCKHAND_KEY:  Dockhand encrypts stored Docker API credentials with this.
  #   PG_PASSWORD:   the EDW superuser password (t_521f96b2). Postgres bootstraps
  #                  the role from it on first start, so it has to be right
  #                  BEFORE start.sh — and until this card a fresh install left
  #                  it on the password the tracked global.env published.
  #   S3_ACCESS_KEY / S3_SECRET_KEY: MinIO's root user, which likewise reads them
  #                  at first start (t_521f96b2).
  #   AIRFLOW_ADMIN_PW / SUPERSET_ADMIN_PW / VERISIM_DB_PW: the console and source
  #                  database passwords (t_8bfb10c8). Their services apply them at
  #                  FIRST INIT only, which is why fill_env carries them into the
  #                  .env now and patch_global_secret_if_missing (below) never
  #                  overwrites a concrete value on a re-run.
  # They are written into .env files and never leave this machine.
  log "Generating secrets..."
  FERNET_KEY=$(generate_fernet_key)
  SHARED_SECRET=$(generate_secret)
  DOCKHAND_KEY=$(generate_encryption_key)
  PG_PASSWORD=$(generate_password)
  S3_ACCESS_KEY=$(generate_s3_access_key)
  S3_SECRET_KEY=$(generate_password)
  # Console credentials (261220): ONE universal console password for every web
  # console (CloudBeaver, Superset, Airflow, Marmot); the source database role
  # keeps its own distinct password. Never the shared session secret.
  CONSOLE_PW=$(generate_console_password)
  AIRFLOW_ADMIN_PW="$CONSOLE_PW"
  SUPERSET_ADMIN_PW="$CONSOLE_PW"
  MARMOT_ADMIN_PW="$CONSOLE_PW"
  VERISIM_DB_PW=$(generate_password)
  # Marmot catalog secrets (261220): internal DB role, credential-encryption key,
  # read-only EDW role.
  MARMOT_DB_PW=$(generate_password)
  MARMOT_ENC_KEY=$(generate_encryption_key)
  MARMOT_READER_PW=$(generate_password)
  # Both floors are asserted, not assumed: they are the same ones
  # generate-secrets.sh enforces, and a value below either one leaves a host
  # that cannot boot the service (MinIO refuses < 8-char root secrets outright).
  if [ "${#PG_PASSWORD}" -lt 16 ]; then
    err "generated POSTGRES_PASSWORD is only ${#PG_PASSWORD} chars — refusing to write it"
  fi
  if [ "${#S3_SECRET_KEY}" -lt "$MINIO_MIN_SECRET_LEN" ]; then
    err "generated S3_SECRET_KEY is ${#S3_SECRET_KEY} chars, MinIO requires >= ${MINIO_MIN_SECRET_LEN}"
  fi
  if [ "${#S3_ACCESS_KEY}" -lt 3 ]; then
    err "generated S3_ACCESS_KEY is ${#S3_ACCESS_KEY} chars, MinIO requires >= 3"
  fi

  # --- Ask about the internal container registry ----------------------------
  # 261209 (t_2c9dfdd8): ASK ONLY IF A STACK STILL INTERPOLATES IT. The prompt
  # existed because the minio/mc images lived in no public registry and
  # ${MINIO_REGISTRY} had no default that resolved. The objectstore stack replaced
  # them with public digests, so on a current tree the question has no consumer —
  # asking it would be a fresh install being told to supply a value nothing reads.
  # The grep is the condition rather than a deletion because the key, its
  # substitution and the sentinel guard are removed as ONE unit by a follow-up card;
  # until then this block stays correct if anything ever interpolates it again.
  if grep -rqs 'MINIO_REGISTRY' "$INSTALL_DIR"/*/compose.yaml 2>/dev/null; then
  INTERNAL_REGISTRY="${INTERNAL_REGISTRY:-}"
  if [[ -z "$INTERNAL_REGISTRY" ]]; then
    log "Asking for the internal registry host (a stack interpolates \${MINIO_REGISTRY})..."
    printf 'Internal container registry host (blank to skip): ' >&2
    read -r INTERNAL_REGISTRY || INTERNAL_REGISTRY=""
  fi
  if [[ -n "$INTERNAL_REGISTRY" ]]; then
    log "Internal registry: ${INTERNAL_REGISTRY}"
  else
    warn "No internal registry set, and a compose file interpolates \${MINIO_REGISTRY}."
    warn "  That stack will render registry.invalid and cannot be PULLED on a fresh host."
    warn "  Re-run with INTERNAL_REGISTRY=<host> or set MINIO_REGISTRY in global.env."
  fi
  else
    log "Internal registry: not asked — no compose file interpolates \${MINIO_REGISTRY}"
  fi

  # --- Generate .env files -------------------------------------------------
  # Every service subdirectory contains a .env.example template with
  # placeholder tokens.  fill_env substitutes all placeholders and writes
  # the final .env alongside the compose.yaml.
  # Existing .env files are never overwritten — safe to re-run after a
  # partial or failed install.
  #
  # Both paths chmod 600, because these files hold the host's live credentials
  # (t_bec3549f). The template being copied is world-readable and the redirect in
  # fill_env inherits the umask (0644 under the default root umask 0022), and a
  # file that already exists keeps whatever mode it was created with. The chmod is
  # PER TARGET on purpose: this loop also matches the e2e-testing/logs fixtures, and
  # a recursive chmod over those snapshots is not wanted (t_7c92fc5a). It also
  # covers the two files global-env-sync.py below does not reach — a stack with no
  # compose.yaml (e2e-testing) has no sync target, and the "already exists" branch
  # skips the fill.
  log "Generating .env files..."
  while IFS= read -r -d '' example; do
    dir=$(dirname "$example")
    target="${dir}/.env"
    if [[ -f "$target" ]]; then
      chmod 600 "$target"
      log "Skipping ${target} (already exists)"
      continue
    fi
    fill_env "$example" "$target" \
      "$IP" "$TZ_VAL" "$INSTALL_DIR" \
      "$FERNET_KEY" "$SHARED_SECRET" "$DOCKHAND_KEY" "$CONF_DIR" \
      "$AIRFLOW_ADMIN_PW" "$SUPERSET_ADMIN_PW" "$VERISIM_DB_PW"
    chmod 600 "$target"
    log "Generated ${target}"
  done < <(find . -name '.env.example' -print0)

  # --- Patch global.env ----------------------------------------------------
  # global.env stores variables shared across all services and uses the same
  # placeholder tokens as the .env.example files.  It must be filled in before
  # global-env-sync.py runs because that script reads it as its source of truth.
  sed -i \
    -e "s|YOUR_SERVER_IP|${IP}|g" \
    -e "s|YOUR_INSTALL_DIR|${INSTALL_DIR}|g" \
    -e "s|YOUR_CONF_DIR|${CONF_DIR}|g" \
    -e "s|YOUR_TIMEZONE|${TZ_VAL}|g" \
    -e "s|YOUR_HOSTNAME|$(hostname -s 2>/dev/null || echo localhost)|g" \
    global.env

  # The five app secrets too — global-env-sync.py pushes every variable global.env
  # defines into each service .env, so a secret left at its shipped default in
  # global.env OVERWRITES the per-host value fill_env just generated.  That is
  # how the published defaults of b18088e came to be live on every host
  # (t_35b04ad9), and the same mechanism carried the published EDW/MinIO
  # credentials through until the patch calls below covered them (t_521f96b2).
  # patch_global_secret replaces a shipped default only, so a re-run against a
  # live instance keeps that host's values.
  # --- SUPERSET_SECRET_KEY: record the outgoing keys BEFORE patching --------
  # A tree reset restores this key's sentinel and the patch below writes a fresh
  # one — while the Superset metadata DB, which lives in the postgres stack,
  # survives the reset holding ciphertext under the OLD key. That is the outage
  # on dev/106 (kanban t_afa0c93e / t_002d0cd4): every stored connection became
  # unreadable and nothing said so. scripts/superset-secret-key.sh records what
  # the old key might be (global.env, superset/.env, the running container,
  # superset/.env.bak-*) and REFUSES the patch when it can prove ciphertext
  # exists with no key to re-encrypt it. `finish`, after the sync below, does
  # the re-encryption and verifies it. Nothing is written by `capture`.
  SUPERSET_ROTATING=false
  SUPERSET_KEY_BEFORE="$(awk 'index($0,"SUPERSET_SECRET_KEY=")==1 {
      v=substr($0,21); sub(/[ \t]*#.*$/,"",v); gsub(/^[ \t]+|[ \t]+$/,"",v); print v; exit }' global.env)"
  if is_shipped_default "$SUPERSET_KEY_BEFORE"; then
    SUPERSET_ROTATING=true
    log "SUPERSET_SECRET_KEY is still the tree's default — this install rotates it"
  fi
  KEY_TOOL="scripts/superset-secret-key.sh"
  if [ -x "$KEY_TOOL" ]; then
    bash "$KEY_TOOL" capture || warn "SUPERSET_SECRET_KEY candidate capture failed"
    if [ "$SUPERSET_ROTATING" = true ]; then
      bash "$KEY_TOOL" guard || err "refusing to rotate SUPERSET_SECRET_KEY — see the report above (nothing was written)"
    fi
  else
    warn "scripts/superset-secret-key.sh is missing — a SUPERSET_SECRET_KEY rotation"
    warn "  here cannot be re-encrypted; Superset's stored connection passwords would"
    warn "  become unreadable (see global.env, Secrets)."
  fi

  patch_global_secret AIRFLOW_SECRET_KEY  "$SHARED_SECRET"
  patch_global_secret AIRFLOW_JWT_SECRET  "$SHARED_SECRET"
  patch_global_secret SUPERSET_SECRET_KEY "$SHARED_SECRET"
  patch_global_secret AIRFLOW_FERNET_KEY  "$FERNET_KEY"
  patch_global_secret ENCRYPTION_KEY      "$DOCKHAND_KEY"
  # CloudBeaver's console login, same reasoning (t_29683062).  These two MUST
  # be patched here as well as in generate-secrets.sh: compose.yaml reads them
  # with a :? guard, so a sentinel that survived this install would stop the
  # cloudbeaver stack from starting rather than falling back to a default.
  patch_global_secret CB_ADMIN_NAME       "$(generate_cb_admin_name)"
  patch_global_secret CB_ADMIN_PASSWORD   "$CONSOLE_PW"
  # Universal console password (261220) + Marmot catalog secrets. The alias keys
  # already get $CONSOLE_PW above/below; these add the primary key and the keys
  # of the Marmot stack (own Postgres role, stored-credential key, EDW reader).
  patch_global_secret_if_missing CONSOLE_PASSWORD        "$CONSOLE_PW"
  patch_global_secret_if_missing MARMOT_ADMIN_PASSWORD   "$MARMOT_ADMIN_PW"
  patch_global_secret_if_missing MARMOT_DB_PASSWORD      "$MARMOT_DB_PW"
  patch_global_secret_if_missing MARMOT_ENCRYPTION_KEY   "$MARMOT_ENC_KEY"
  patch_global_secret_if_missing MARMOT_READER_PASSWORD  "$MARMOT_READER_PW"
  # The EDW and MinIO credentials (t_521f96b2).  Same rule, same reason, and the
  # reason the rule exists at all: while global.env still holds one of the values
  # this tree published (postgres / admin / adminadmin) these go in, and on a
  # re-run against a live instance that host's own values survive untouched.
  # Until this block landed, install.sh generated nothing for these three, so a
  # FRESH install left global.env — and therefore every service .env, through
  # the sync below — on the published superuser password.
  #
  # PG_ROTATING is read BEFORE the patch, for the warning below: whether the
  # patch replaced a shipped default is not visible afterwards.
  PG_ROTATING=false
  if is_shipped_default "$(sed -n 's|^POSTGRES_PASSWORD=||p' global.env | head -1 | sed 's/[[:space:]]*#.*$//')"; then
    PG_ROTATING=true
  fi
  patch_global_secret POSTGRES_PASSWORD    "$PG_PASSWORD"
  patch_global_secret S3_ACCESS_KEY        "$S3_ACCESS_KEY"
  patch_global_secret S3_SECRET_KEY        "$S3_SECRET_KEY"
  # The console / source passwords (t_8bfb10c8) take the OTHER patcher: a fresh
  # install's template carries a sentinel and this writes the generated value,
  # while a re-run against a live host keeps whatever concrete value is already
  # there — the published default included. See patch_global_secret_if_missing.
  patch_global_secret_if_missing AIRFLOW_WWW_USER_PASSWORD "$AIRFLOW_ADMIN_PW"
  patch_global_secret_if_missing SUPERSET_ADMIN_PASSWORD   "$SUPERSET_ADMIN_PW"
  patch_global_secret_if_missing VERISIM_POSTGRES_PASSWORD "$VERISIM_DB_PW"
  # Writing global.env is NOT the rotation, for this one credential
  # (t_521f96b2). POSTGRES_PASSWORD is the password of a live Postgres ROLE: on
  # a fresh host nothing is running yet and the container bootstraps the role
  # from this value, so writing it IS the rotation; on an already-provisioned
  # host the role keeps the old password, every consumer of this file stops
  # authenticating, and start.sh's EDW-credential gate fails the stack. The
  # container probe is what tells the two apart — generate-secrets.sh prints the
  # same sequence, and an installer re-run must not be quieter about it.
  if [ "${PG_ROTATING:-false}" = true ] \
     && docker inspect -f '{{.State.Running}}' postgres 2>/dev/null | grep -q true; then
    warn "POSTGRES_PASSWORD was the EDW superuser password of an already-running Postgres."
    warn "  The new value is in global.env and every service .env, but the ROLE still has"
    warn "  the old password — writing the file is not the rotation. Finish it, in this order:"
    warn "    docker exec postgres psql -U postgres -c \"ALTER USER postgres WITH PASSWORD '<new>';\""
    warn "  then RECREATE airflow (its dbt profile reads POSTGRES_PASSWORD from the"
    warn "  environment) and re-point Superset's stored database URI:"
    warn "    docker exec superset superset set-database-uri -d Grocery -u '<uri with the new password>'"
    warn "  See global.env (Secrets) and docs/edw-credential.md."
  fi

  # global.env is TRACKED as 100755, so a fresh clone starts world-readable and git
  # cannot express 0600 — this chmod is the only mechanism that carries it
  # (t_bec3549f). It has to run after the secret patches above, which rewrite the
  # file in place, and before global-env-sync.py reads it as its source of truth:
  # every service .env inherits these values, and the file sits beside them on disk.
  # NOT a `umask 077` for the whole script: that would also hit `bash init.sh` below,
  # whose `mkdir -p $CONF/airflow/{logs,config,plugins,data}` only chmods `logs`, so
  # config/plugins/data would come out 0700 root:root and airflow (uid 1000) would
  # lose read access to its own mounts.
  chmod 600 global.env

  # --- Sync global env vars ------------------------------------------------
  # global-env-sync.py reads global.env and pushes every variable it defines
  # into each service's .env file.  This keeps shared values (IP, TZ, CONF,
  # STACKS, etc.) consistent without duplicating them in every template.
  log "Syncing global env vars..."
  python3 global-env-sync.py

  # --- Finish a SUPERSET_SECRET_KEY rotation --------------------------------
  # The sync above just pushed the new key into superset/.env, so the running
  # container (if any) is now the odd one out and the stored ciphertext is under
  # the key `capture` recorded. Re-encrypt it and verify — or, if the stack is
  # not up, leave the marker start.sh drains. Reported as an error, not a
  # warning: until it succeeds Superset cannot read its stored connections.
  if [ "${SUPERSET_ROTATING:-false}" = true ] && [ -x "${KEY_TOOL:-}" ]; then
    bash "$KEY_TOOL" finish || err "SUPERSET_SECRET_KEY was rotated but the metadata DB was not re-encrypted — run: bash scripts/superset-secret-key.sh status"
  fi

  # --- Seed _conf/ and start stacks -----------------------------------------
  # init.sh creates all runtime directories under CONF_DIR and copies seed
  # config files (superset_config.py, meltano.yml, etc.) into place so
  # containers have their initial configuration on first boot.
  log "Seeding _conf/ directories..."
  bash init.sh

  # start.sh brings up every Docker Compose stack in the correct dependency
  # order (postgres first, then all dependents).
  log "Starting all stacks..."
  bash start.sh

  # --- Adopt stacks into Dockhand ------------------------------------------
  adopt_stacks

  # --- Seed Superset dashboards (background) -------------------------------
  # superset init takes 20-40 min on first run, so the wait runs in the
  # background. install.sh exits after printing the service table; the seed
  # completes on its own and logs to SUPERSET_LOG.
  #
  # The seed is gated on the marts (see superset_dashboards) and normally
  # DEFERS here: the first `transform` is an Airflow run away — the operator has
  # not even triggered the DAG yet — so seeding now would land its charts with
  # no tables behind them. Deferred is not a failure and this background job
  # cannot carry the install's exit status; the verdict belongs to
  # `--dashboards-only`, the re-run the deferral names.
  local SUPERSET_LOG=/tmp/superset-dashboards.log
  (
    if wait_for_superset; then
      if superset_dashboards; then
        log "Dashboard seed complete."
      else
        warn "Dashboard seed INCOMPLETE — see the report above."
        warn "  re-run once the marts exist: bash ${INSTALL_DIR}/install.sh --dashboards-only"
      fi
    fi
  ) >> "$SUPERSET_LOG" 2>&1 &
  log "Superset dashboard seed running in background — tail $SUPERSET_LOG to monitor"

  # --- Done ----------------------------------------------------------------
  print_services "$IP"
}

# ============================================================
# --dashboards-only — re-run just the dashboard seed + gates against an
# already-installed host (no clone, no start.sh, no prompts). This is the
# re-run the deferred message points at, and it is where the seed's verdict
# decides an exit status: `err` (exit 1) when the seed ran and left Superset
# incomplete, `DASH_STRICT=0` to downgrade that to a warning. Idempotent (each
# chart is PUT over its existing row, scoped to its own dataset), so it is safe
# to repeat — and repeating it is how an instance heals.
#
# install.sh has no state file and no machine claim to fold the verdict into —
# and the install path's seed runs in a background subshell, so the install's
# own exit status cannot carry it. This mode is the single place that can, which
# is why the verdict lives here instead of a stray `exit 1` at the bottom.
# ============================================================
if [[ "$DASHBOARDS_ONLY" == "1" ]]; then
  # No clone in this mode: use the tree we were pointed at, else the fallback.
  [[ -d "$INSTALL_DIR" || ! -d "$FALLBACK_DIR" ]] || INSTALL_DIR="$FALLBACK_DIR"
  [[ -d "$INSTALL_DIR" ]] || err "no installed tree at ${INSTALL_DIR} (set INSTALL_DIR=/path/to/data-lab)"
  cd "$INSTALL_DIR"
  command -v docker >/dev/null 2>&1 || err "docker not found on this host"
  log "Superset dashboards only (--dashboards-only) in ${INSTALL_DIR}"
  DASH_BAD=0
  superset_dashboards || DASH_BAD=1
  if [[ "$DASH_BAD" == "1" && "$DASH_STRICT" == "1" ]]; then
    err "Superset dashboards incomplete — see the report above."
  fi
  if [[ "$DASH_BAD" == "1" ]]; then
    warn "Superset dashboards incomplete — DASH_STRICT=0, so this run still exits 0."
  fi
  log "dashboards-only complete."
  exit 0
fi

main "$@"
