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
#   11. Launch background job: wait for Superset, then import the bundled
#       dashboards — but only once the marts exist. Before the first `transform`
#       their datasets have no tables behind them and the charts land unable to
#       render, so the import DEFERS there and names the re-run command
#       (`install.sh --dashboards-only`, see the block above main).
#   12. Print service table with URLs and default credentials
# =============================================================

# GitHub repo to clone and the preferred install location.
# FALLBACK_DIR is used if /opt is not writable by the current user.
# INSTALL_DIR can be overridden from the environment — `--dashboards-only` uses
# that (and FALLBACK_DIR) to find the tree it is re-running the import against.
REPO_URL="https://github.com/smitimus/data-lab.git"
INSTALL_DIR="${INSTALL_DIR:-/opt/data-lab}"
FALLBACK_DIR="${HOME}/data-lab"

# AUTO_YES=true skips all interactive prompts (set via -y / --yes flag).
# Used for automated testing; equivalent to pressing Enter/Y at every prompt.
# DASHBOARDS_ONLY=1 (--dashboards-only) runs just the bundled-dashboard import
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
#   YOUR_INTERNAL_REGISTRY  → registry host holding the minio/mc digests
#                             (261004, t_868ff102). Prompted for, NOT guessed:
#                             minio/compose.yaml reads ${MINIO_REGISTRY} and there
#                             is no public default that resolves, because those
#                             images exist in no public registry. Left unfilled it
#                             keeps `registry.invalid`, which cannot resolve — so a
#                             FRESH slot fails loudly at pull rather than pulling
#                             the wrong bytes.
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
    [[ $i -ge $max ]] && { warn "Superset not ready after ${max}s — import dashboards manually."; return 1; }
    [[ $((i % 60)) -eq 0 ]] && log "Still waiting for Superset... (${i}s elapsed)"
  done
  log "Superset is healthy."
}

# ------------------------------------------------------------
# Superset dashboards — import the bundled zips only once the marts exist,
# then report per object what actually landed. Same contract as
# scripts/app-layer.sh step 8b on the infra host, so both hosts behave alike.
#
# The zips in superset/dashboards/ carry one Superset dataset per mart table.
# Imported before the first `transform` has run — which at install time is
# always the case, the first pipeline run is triggered by hand afterwards —
# those datasets have no table behind them, the charts land unable to render,
# and Superset still answers HTTP 200 {"message": "OK"} for a bundle it only
# partly placed, 422 for one it rejected. The old step threw the response body
# away (`> /dev/null`) and logged "Imported <zip>" for any status curl could
# complete, so a rejected or half-landed bundle looked exactly like a good one.
# Dev, 2026-09-21: 18 charts with query_context null — exactly this bundle's
# charts — which is what the gate fails on (e2e-testing/full-cycle.sh phase 8).
#
# So this block: waits (bounded) for the mart schema and DEFERS loudly, naming
# the re-run command, when it is not there yet; imports idempotently with
# overwrite=true; then reads Superset's own meta DB and reports per object,
# plus the gate's own two assertions (datasource_id, query_context). Deferred
# is not a failure — but an import that ran and left Superset incomplete is,
# and it is the exit status of `--dashboards-only` (DASH_STRICT=0 downgrades it).
# ------------------------------------------------------------
SUP_URL="${SUP_URL:-http://localhost:8088}"
SUP_META_DB="${SUP_META_DB:-superset}"   # Superset's own meta DB, in the postgres container
EDW_DB="${EDW_DB:-grocery}"              # the DB holding the mart schema
DASH_DIR="${DASH_DIR:-}"                 # defaulted against INSTALL_DIR in superset_dashboards()
RETIRED_LIST="${RETIRED_LIST:-}"         # idem (superset/dashboards/retired_dashboards.txt)
MART_MIN="${MART_MIN:-42}"               # the gate's bar: 42 mart relations (full-cycle.sh 8b)
DASH_MIN="${DASH_MIN:-11}"               # the gate's bar: 11+ dashboards
DASH_WAIT="${DASH_WAIT:-120}"            # seconds to wait for the first transform
DASH_STRICT="${DASH_STRICT:-1}"          # 1 = an incomplete import fails the re-run

# ------------------------------------------------------------
# psql_q DB SQL -> rows, unaligned, no trailing blanks (empty on any failure).
# Reads Superset's own meta DB and the EDW through the running postgres
# container; every failure is an empty answer, never a set -e abort.
# ------------------------------------------------------------
psql_q() {
  { docker exec postgres psql -U postgres -d "$1" -tAc "$2" 2>/dev/null || true; } | sed 's/[[:space:]]*$//'
}

# ------------------------------------------------------------
# zipquery ZIP MODE(tables|counts|passwords|uuids:KIND) — read the bundle
# itself, no Superset needed: which mart tables it expects, the password map
# the importer wants, and the uuid of every object it carries.
# ------------------------------------------------------------
zipquery() {
  python3 -c '
import json, re, sys, zipfile

path, mode = sys.argv[1], sys.argv[2]
z = zipfile.ZipFile(path)
names = [n for n in z.namelist() if n.endswith(".yaml")]

def field(name, key):
    body = z.read(name).decode("utf-8", "replace")
    m = re.search(r"^" + key + r":\s*(\S+)", body, re.M)
    return m.group(1) if m else None

def label(name):
    # full value, spaces included (slice_name / dashboard_title carry them)
    body = z.read(name).decode("utf-8", "replace")
    for key in ("slice_name", "dashboard_title", "table_name"):
        m = re.search(r"^" + key + r":\s*(.+?)\s*$", body, re.M)
        if m:
            return m.group(1).strip().strip("\"")
    return name.rsplit("/", 1)[1][:-5]

def of(kind):
    return [n for n in names if ("/" + kind + "/") in n]

if mode == "tables":
    for n in of("datasets"):
        print("%s.%s" % (field(n, "schema") or "mart", field(n, "table_name")))
elif mode == "counts":
    print(" ".join("%s=%d" % (k, len(of(k))) for k in ("dashboards", "charts", "datasets", "databases")))
elif mode == "passwords":
    print(json.dumps({n.split("/", 1)[1]: "postgres" for n in of("databases")}))
elif mode.startswith("uuids:"):
    for n in of(mode.split(":", 1)[1]):
        u = field(n, "uuid")
        if u:
            print("%s\t%s" % (u.lower(), label(n)))
' "$1" "$2" 2>/dev/null || true
}

count_matches() { # NEEDLES HAYSTACK -> how many needles appear exactly in haystack
  { printf '%s\n' "$1" | grep -Fxf <(printf '%s\n' "$2") || true; } | grep -c . || true
}
missing_of() {    # NEEDLES HAYSTACK -> the needles absent from haystack
  printf '%s\n' "$1" | grep -Fxv -f <(printf '%s\n' "$2") || true
}

needed_mart_tables() { # every mart table the bundled dashboards need, deduped
  local zip
  for zip in "$DASH_DIR"/*.zip; do
    [[ -f "$zip" ]] || continue
    zipquery "$zip" tables
  done | sort -u
}

# ------------------------------------------------------------
# wait_for_marts — 0 = the first transform has landed, 1 = it has not (and
# says what is missing). `information_schema.tables where table_schema='mart'`
# is the cheap probe: dbt materialises all 42 mart models as tables, so the
# count climbs as the CTAS statements land. Bounded by DASH_WAIT.
# ------------------------------------------------------------
wait_for_marts() {
  local waited=0 n=0 have="" missing="" needed
  needed="$(needed_mart_tables)"
  if [[ -z "$needed" ]]; then
    log "bundled dashboards reference no mart tables"
    return 0
  fi
  while :; do
    have="$(psql_q "$EDW_DB" "select table_name from information_schema.tables where table_schema='mart'")"
    n="$(printf '%s\n' "$have" | grep -c . || true)"
    missing="$(missing_of "$(printf '%s\n' "$needed" | cut -d. -f2)" "$have")"
    if [[ -z "$missing" && "${n:-0}" -ge "$MART_MIN" ]]; then
      log "marts ready: $n tables in mart, every bundled dataset resolves"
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
# report_import_body FILE — Superset reports per-object failures in the
# response body only (the HTTP status alone cannot distinguish "imported
# everything" from "dropped half the bundle"), so the body is printed, not
# discarded.
# ------------------------------------------------------------
report_import_body() {
  [[ -s "$1" ]] || { warn "  (empty response body)"; return 0; }
  python3 -c '
import json, sys

raw = open(sys.argv[1]).read().strip()
try:
    doc = json.loads(raw)
except Exception:
    print("    " + raw[:1000].replace("\n", " "))
    raise SystemExit(0)
if isinstance(doc, dict) and len(doc) == 1 and isinstance(doc.get("message"), str):
    print("    " + doc["message"])
else:
    for line in json.dumps(doc, indent=2)[:1500].splitlines():
        print("    " + line)
' "$1" || true
}

# ------------------------------------------------------------
# console_password KEY — the admin password this host is actually running.
#
# The console/source passwords are generated per host (t_8bfb10c8), so the
# installer can no longer present the literal `admin` to Superset's API. Read
# the value from the file the service itself reads — superset/.env — then from
# global.env (the declaration it is synced from). Only when NEITHER carries one
# does this return the published `admin`: that is a slot which has not had the
# t_8bfb10c8 deploy yet, where `admin` is exactly what Superset's admin row
# still holds. Anywhere the key exists, the generated value is used.
# ------------------------------------------------------------
console_password() {
  local key="$1" f v
  for f in superset/.env global.env; do
    [ -f "$f" ] || continue
    v="$(sed -n "s|^${key}=||p" "$f" | head -1 | sed 's/[[:space:]]*#.*$//')"
    [ -n "$v" ] && { printf '%s' "$v"; return 0; }
  done
  warn "  ${key} is not in superset/.env or global.env — falling back to the"
  warn "  pre-t_8bfb10c8 published value; run the next deploy to generate it."
  printf 'admin'
}

# ------------------------------------------------------------
# superset_token — an admin JWT from Superset's own login endpoint, or "" on any
# failure. Shared by the import and the retire step so both authenticate the
# same way and the credentials live in one place.
# ------------------------------------------------------------
superset_token() {
  local pw body
  pw="$(console_password SUPERSET_ADMIN_PASSWORD)"
  body="$(SUPERSET_PW="$pw" python3 -c 'import json,os; print(json.dumps({"username":"admin","password":os.environ["SUPERSET_PW"],"provider":"db"}))' 2>/dev/null)"
  curl -s --max-time 15 -X POST "$SUP_URL/api/v1/security/login" \
      -H 'Content-Type: application/json' \
      --data-binary "$body" \
      | python3 -c 'import json,sys;print(json.load(sys.stdin).get("access_token",""))' 2>/dev/null || true
}

# ------------------------------------------------------------
# import_dashboards — 0 = every zip imported; 1 = at least one did not (detail
# printed). Captures the HTTP status AND the response body of every import.
# ------------------------------------------------------------
import_dashboards() {
  local tok zip pw_json code body rc=0
  tok="$(superset_token)"
  if [[ -z "$tok" ]]; then
    warn "could not authenticate to Superset (admin + the password in global.env) — dashboards NOT imported"
    warn "  re-run once Superset is healthy: bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 1
  fi
  for zip in "$DASH_DIR"/*.zip; do
    [[ -f "$zip" ]] || continue
    pw_json="$(zipquery "$zip" passwords || echo '{}')"
    [[ -n "$pw_json" ]] || pw_json='{}'
    body="$(mktemp)"
    # overwrite=true is what makes a re-run work at all: Superset 4.1.2 rejects
    # the whole bundle with 422 ("already exists and `overwrite=true` was not
    # passed") when a bundled dashboard uuid is already present, and that
    # rejection is atomic. Existing charts/datasets are returned untouched by
    # the importer, so repeating this is safe.
    code="$(curl -s --max-time 300 -o "$body" -w '%{http_code}' \
        -X POST "$SUP_URL/api/v1/dashboard/import/" \
        -H "Authorization: Bearer ${tok}" -H 'Accept: application/json' \
        -F "formData=@$zip" -F "passwords=$pw_json" -F 'overwrite=true' 2>/dev/null || echo 000)"
    if [[ "$code" == "200" ]]; then
      log "imported $(basename "$zip") (HTTP 200, overwrite=true)"
    else
      warn "import $(basename "$zip") -> HTTP $code (nothing was imported: the request is atomic)"
      report_import_body "$body"
      rc=1
    fi
    rm -f "$body"
  done
  return $rc
}

sup_uuid_list() { # KIND(dashboards|charts|datasets) -> every uuid Superset already has
  case "$1" in
    dashboards) psql_q "$SUP_META_DB" "select uuid from dashboards" ;;
    charts)     psql_q "$SUP_META_DB" "select uuid from slices" ;;
    datasets)   psql_q "$SUP_META_DB" "select uuid from tables" ;;
  esac | tr 'A-Z' 'a-z'
}

check_zip_landed() { # ZIP — per-object: did every bundled object make it into Superset?
  local zip="$1" kind pairs uuids have total landed bad=0
  for kind in dashboards charts datasets; do
    pairs="$(zipquery "$zip" "uuids:$kind")"
    total="$(printf '%s\n' "$pairs" | grep -c . || true)"
    [[ "${total:-0}" -gt 0 ]] || continue
    uuids="$(printf '%s' "$pairs" | cut -f1)"
    have="$(sup_uuid_list "$kind")"
    landed="$(count_matches "$uuids" "$have")"
    if [[ "$landed" == "$total" ]]; then
      log "  $(basename "$zip"): $landed/$total $kind present in Superset"
    else
      warn "$(basename "$zip"): only $landed/$total $kind present — MISSING:"
      missing_of "$uuids" "$have" | while IFS= read -r u; do
        [[ -n "$u" ]] || continue
        printf '%s\n' "$pairs" | grep -F "$u" | cut -f2 | sed 's/^/      /'
      done
      bad=1
    fi
  done
  return $bad
}

# ------------------------------------------------------------
# retire_dashboards LIST — delete the dashboards an OLDER bundle shipped and the
# current one does not (superset/dashboards/retired_dashboards.txt, which carries
# the why for each). The import is additive: `overwrite=true` re-creates and
# updates everything a bundle carries and deletes nothing, so an instance that
# imported an older bundle would keep such a dashboard — with tiles bound to
# charts that no longer exist — forever. Idempotent: a uuid that is not present
# is a no-op, and the DELETE goes through the API so Superset's own relationship
# handling runs. 0 = retired (or already absent); 1 = at least one delete failed.
# ------------------------------------------------------------
retire_dashboards() { # LIST
  local list="${1:-}" uuid title id tok code body killed=0 bad=0
  [[ -n "$list" && -f "$list" ]] || return 0
  tok="$(superset_token)"
  if [[ -z "$tok" ]]; then
    warn "could not authenticate to Superset (admin + the password in global.env) — retired dashboards NOT removed"
    return 1
  fi
  body="$(mktemp)"
  while read -r uuid title || [[ -n "$uuid" ]]; do
    uuid="$(printf '%s' "$uuid" | tr -d '[:space:]')"
    [[ -n "$uuid" ]] || continue
    [[ "$uuid" == \#* ]] && continue
    [[ "$uuid" == "uuid" ]] && continue
    id="$(psql_q "$SUP_META_DB" "select id from dashboards where uuid = '$uuid'")"
    if [[ -z "$id" ]]; then
      continue
    fi
    code="$(curl -s --max-time 30 -o "$body" -w '%{http_code}' \
        -X DELETE "$SUP_URL/api/v1/dashboard/$id" \
        -H "Authorization: Bearer $tok" 2>/dev/null || echo 000)"
    if [[ "$code" == "200" || "$code" == "404" ]]; then
      log "  retired dashboard '$title' (id=$id, uuid=$uuid) — not in the bundle any more"
      killed=$((killed + 1))
    else
      warn "retire '$title' (id=$id) -> HTTP $code"
      report_import_body "$body"
      bad=1
    fi
  done < "$list"
  rm -f "$body"
  [[ "$killed" -gt 0 ]] && log "  $killed retired dashboard(s) removed"
  return $bad
}

# ------------------------------------------------------------
# reconcile_dashboard_links LIST — after the import, make each bundled dashboard's
# LINKS (dashboard_slices) equal the chart ids its position_json names.
#
# WHY the import alone is not enough
# ----------------------------------
# A Superset dashboard stores its charts twice: position_json (the tiles, each
# CHART node naming a slice id) and dashboard_slices (the chart -> dashboard
# links the app hydrates from). Superset's importer only ADDS to the second one
# — superset/commands/dashboard/importers/v1/__init__.py inserts an entry for
# every chart the imported layout names and never removes what an earlier
# import, seed or `superset-setup` run left behind. A chart that is linked but
# not placed in the layout is still DRAWN: the frontend appends it. So an
# instance that has seen two generations of the same chart renders both:
#
#   dash 3 "Grocery Overview"  16 tiles for the 8 charts its layout names
#   dash 1 "Grocery Operations" 90 tiles for the 10 its layout names
#
# (measured 2026-09-21 on test: `comps` in the DOM gate == the linked-slice
# count, 16 and 90 — every API and DB gate answered 200/0 through it.)
#
# and the mirror image: superset/setup.py's grocery seed *replaces* dash 3's
# links with its own chart generation, so the layout's ids end up unlinked and
# those 8 tiles render "There is no chart definition associated with this
# component". Both directions are the same invariant:
#
#        dashboard_slices  ==  the slice ids position_json names
#
# WHAT IT DOES
# ------------
# For the dashboards THIS import just shipped (their uuids come from the bundle):
# unlink the links the layout does not name, and re-link anything the layout
# names that is not linked. A chart the layout names is therefore never
# unlinked, a dashboard whose layout names no chart is left untouched, and no
# `slices` row is ever created or deleted — only the M2M relation is rewritten.
# A layout slot whose slice row does not exist anywhere (a dangling tile) is
# reported and fails the run: that tile cannot render.
#
# The relation has no REST setter (DashboardPutSchema carries no `charts`
# field), and Superset's own importer writes the table directly, so this does
# too — through the same psql path as the rest of the gate. Idempotent: a
# second run reports "0 unlinked / 0 linked".
# ------------------------------------------------------------
reconcile_dashboard_links() { # LIST (uuid<TAB>title lines)
  local list="${1:-}" uuids out pre post
  local unlinked=0 linked=0 dangling=0 bad=0
  [[ -n "$list" ]] || return 0
  # Only uuid-shaped lines: a bundle file whose uuid could not be read must not
  # turn into a SQL fragment.
  uuids="$(printf '%s\n' "$list" | cut -f1 | tr 'A-Z' 'a-z' \
           | grep -E '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' \
           | sed "s/^/'/; s/\$/'/" | paste -sd, -)"
  [[ -n "$uuids" ]] || return 0

  # `named` = the distinct chart ids the layout names, i.e. the contract. Every
  # query below is scoped by it, and the delete only touches dashboards that name
  # at least one chart, so an empty or odd layout can never blank a dashboard.
  local named="select distinct d.id as dashboard_id, (e.v->'meta'->>'chartId')::int as slice_id
                 from dashboards d, jsonb_each(d.position_json::jsonb) as e(k, v)
                where d.id in (select id from targets)
                  and e.v->>'type' = 'CHART'
                  and e.v->'meta'->>'chartId' ~ '^[0-9]+\$'"
  local targets="select id from dashboards where lower(uuid::text) in ($uuids)"
  local state="select d.id || '|' || d.dashboard_title || '|'
                       || (select count(*) from named n where n.dashboard_id = d.id) || '|'
                       || (select count(*) from dashboard_slices ds where ds.dashboard_id = d.id)
                  from dashboards d where d.id in (select id from targets) order by d.id"

  pre="$(psql_q "$SUP_META_DB" "with targets as ($targets), named as ($named) $state")"

  # what the layout names but Superset has no slice row for (cannot render)
  dangling="$(psql_q "$SUP_META_DB" "
with targets as ($targets),
     named as ($named)
select count(*) from named n where not exists (select 1 from slices s where s.id = n.slice_id)")"

  out="$(psql_q "$SUP_META_DB" "
with targets as ($targets),
     named as ($named),
     dropped as (
       delete from dashboard_slices ds
        where ds.dashboard_id in (select dashboard_id from named)
          and ds.slice_id not in (select slice_id from named)
        returning 1),
     added as (
       insert into dashboard_slices (dashboard_id, slice_id)
       select n.dashboard_id, n.slice_id from named n
        where exists (select 1 from slices s where s.id = n.slice_id)
          and not exists (select 1 from dashboard_slices ds
                           where ds.dashboard_id = n.dashboard_id
                             and ds.slice_id = n.slice_id)
        returning 1)
select (select count(*) from dropped) || '|' || (select count(*) from added)")"

  if [[ -z "$out" ]]; then
    warn "could not reconcile dashboard links — no answer from psql"
    return 1
  fi
  IFS='|' read -r unlinked linked <<<"$out"
  if ! [[ "$unlinked" =~ ^[0-9]+$ && "$linked" =~ ^[0-9]+$ ]]; then
    warn "could not read the reconcile result (${out}) — links NOT verified"
    return 1
  fi

  # The post-state, read back: the log shows the invariant, not just the intent.
  post="$(psql_q "$SUP_META_DB" "with targets as ($targets), named as ($named) $state")"

  local did dtitle slots links was
  while IFS='|' read -r did dtitle slots links; do
    [[ -n "${did:-}" ]] || continue
    was="$(printf '%s\n' "$pre" | awk -F'|' -v id="$did" '$1 == id {print $4}')"
    if [[ "$slots" == "$links" ]]; then
      printf '        dashboard %s "%s": %s tile link(s) for %s layout slot(s)' \
             "$did" "$dtitle" "$links" "$slots"
      [[ "$was" != "$links" ]] && printf ' (was %s)' "$was"
      printf '\n'
    else
      warn "  dashboard ${did} \"${dtitle}\": ${links} link(s) against ${slots} layout slot(s) — the page cannot match the layout"
      bad=1
    fi
  done <<<"$post"

  log "  reconciled: $unlinked orphan link(s) unlinked, $linked missing link(s) linked"
  if [[ "${dangling:-0}" -gt 0 ]]; then
    warn "$dangling layout slot(s) name a chart that does not exist — those tiles cannot render"
    warn "  re-run once Superset has them: bash ${INSTALL_DIR}/install.sh --dashboards-only"
    bad=1
  fi
  return $bad
}

# ------------------------------------------------------------
# prune_superseded_charts LIST — delete the chart ROWS this import displaced.
#
# WHY
# ---
# A dashboard converges onto an existing row through its `slug`, but a CHART has
# no such identity: superset/commands/chart/importers/v1/utils.py's import_chart()
# looks the chart up by `uuid` and nothing else, so an export's chart and the
# scripted seed's chart of the same name on the same dataset are two rows that
# can never merge. On a virgin instance the seed runs first (it is a compose
# service; the import only runs once the marts exist), so the import adds its own
# generation next to the seed's and points the layout at it — Grocery Operations
# ends up with 10 charts named twice (seed ids 9-18, bundle ids 97-106), the
# seed's rows linked to nothing and placed nowhere.
#
# The two generations are not interchangeable rows to keep around: the seed's is
# the FALLBACK a fresh instance renders before the import has run (a wipe cycle
# has no import at all, and full-cycle.sh still certifies 11 dashboards on it),
# and the import's is what every instance that runs the documented install step
# renders. Grocery Operations has one owner — the bundle's layout — so what the
# import displaces is deleted here rather than left as dead rows.
#
# WHAT IT DOES
# ------------
# Deletes a `slices` row only when ALL of these hold:
#   * no dashboard's position_json names it (no tile renders it);
#   * no dashboard links it (dashboard_slices) — the precedent is
#     superset/create_data_quality_dashboard.py's _prune_duplicate_chart():
#     unlink first, and delete only a chart no other dashboard uses (a chart
#     another dashboard still links is kept);
#   * a chart a dashboard THIS IMPORT SHIPPED names carries the same slice_name
#     AND the same datasource_id — i.e. it is a superseded generation of a chart
#     the import placed, never an unrelated chart.
# These three hold for the WHOLE displaced generation only when the seed's own
# dashboards stop adopting a Grocery Operations chart by name alone: dashboard 3
# used to link the seed's "Labor Cost % of Revenue" chart on
# mart_store_weekly_summary, which spared it here as "linked elsewhere"
# (create_missing_dashboards.py now scopes its chart lookup to the dataset its
# definition resolved — t_0f87aab9).
# Scoped to the imported dashboards' uuids, so another dashboard's charts are
# never candidates, and idempotent: a second run finds nothing and reports 0.
# A chart whose DELETE the API refuses (422, still referenced) fails the run —
# the predicate above says it cannot be.
# 0 = nothing to prune, or every delete answered 200/204/404; 1 = a delete failed.
# ------------------------------------------------------------
prune_superseded_charts() { # LIST (uuid<TAB>title lines)
  local list="${1:-}" uuids rows id name tok code body pruned=0 bad=0
  [[ -n "$list" ]] || return 0
  # Only uuid-shaped lines: a bundle file whose uuid could not be read must not
  # turn into a SQL fragment.
  uuids="$(printf '%s\n' "$list" | cut -f1 | tr 'A-Z' 'a-z' \
           | grep -E '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' \
           | sed "s/^/'/; s/\$/'/" | paste -sd, -)"
  [[ -n "$uuids" ]] || return 0

  rows="$(psql_q "$SUP_META_DB" "
with targets as (select id from dashboards where lower(uuid::text) in ($uuids)),
     placed as (
       select distinct (e.v->'meta'->>'chartId')::int as slice_id
         from dashboards d, jsonb_each(d.position_json::jsonb) as e(k, v)
        where d.id in (select id from targets)
          and e.v->>'type' = 'CHART'
          and e.v->'meta'->>'chartId' ~ '^[0-9]+\$'),
     named as (
       select distinct (e.v->'meta'->>'chartId')::int as slice_id
         from dashboards d, jsonb_each(d.position_json::jsonb) as e(k, v)
        where e.v->>'type' = 'CHART'
          and e.v->'meta'->>'chartId' ~ '^[0-9]+\$')
select s.id || '|' || s.slice_name
  from slices s
 where not exists (select 1 from named n where n.slice_id = s.id)
   and not exists (select 1 from dashboard_slices ds where ds.slice_id = s.id)
   and exists (select 1 from slices t join placed p on p.slice_id = t.id
                where t.slice_name = s.slice_name
                  and t.datasource_id is not distinct from s.datasource_id)
 order by s.id")"

  if [[ -z "$rows" ]]; then
    log "  pruned: 0 superseded chart(s) — every chart the import displaces is already gone"
    return 0
  fi
  tok="$(superset_token)"
  if [[ -z "$tok" ]]; then
    warn "could not authenticate to Superset (admin + the password in global.env) — superseded charts NOT pruned"
    return 1
  fi
  body="$(mktemp)"
  while IFS='|' read -r id name; do
    [[ -n "${id:-}" ]] || continue
    [[ "$id" =~ ^[0-9]+$ ]] || continue
    code="$(curl -s --max-time 30 -o "$body" -w '%{http_code}' \
        -X DELETE "$SUP_URL/api/v1/chart/$id" \
        -H "Authorization: Bearer $tok" 2>/dev/null || echo 000)"
    case "$code" in
      200|204|404)
        log "  pruned superseded chart '$name' (id=$id) — the imported layout places the same name on the same dataset"
        pruned=$((pruned + 1)) ;;
      *)
        warn "prune superseded chart '$name' (id=$id) -> HTTP $code"
        report_import_body "$body"
        bad=1 ;;
    esac
  done <<<"$rows"
  rm -f "$body"
  log "  pruned: $pruned superseded chart(s)"
  return $bad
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
    warn "  has not run since the marts appeared; re-run its service:"
    warn "    docker compose -f superset/compose.yaml up -d --force-recreate superset-setup"
    warn "  (the zip import cannot make up this shortfall — it only adds its own dashboards)"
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
# superset_dashboards — 0 = imported and complete, or legitimately deferred;
# 1 = the import ran and left Superset incomplete.
# ------------------------------------------------------------
superset_dashboards() {
  local zip rc=0 imported=0 dash_pairs=""
  [[ -n "$DASH_DIR" ]] || DASH_DIR="${INSTALL_DIR}/superset/dashboards"
  [[ -n "$RETIRED_LIST" ]] || RETIRED_LIST="${DASH_DIR}/retired_dashboards.txt"
  if ! compgen -G "$DASH_DIR/*.zip" >/dev/null 2>&1; then
    log "no bundled dashboards — nothing to import"
    return 0
  fi
  if ! command -v docker >/dev/null 2>&1; then
    warn "docker missing — cannot reach Superset"
    return 1
  fi
  if ! docker inspect -f '{{.State.Running}}' postgres 2>/dev/null | grep -q true; then
    warn "postgres is not running — dashboards NOT imported; re-run:"
    warn "  bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi
  if ! curl -sf --max-time 5 "$SUP_URL/health" -o /dev/null 2>/dev/null; then
    warn "Superset not healthy at $SUP_URL — dashboards NOT imported; re-run:"
    warn "  bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi
  if ! wait_for_marts; then
    warn "deferred: importing now would ship charts whose datasets have no tables behind them"
    warn "  re-run once the first transform has landed, on this host:"
    warn "    bash ${INSTALL_DIR}/install.sh --dashboards-only"
    return 0
  fi
  import_dashboards && imported=1 || rc=1
  for zip in "$DASH_DIR"/*.zip; do
    [[ -f "$zip" ]] || continue
    check_zip_landed "$zip" || rc=1
    dash_pairs+="$(zipquery "$zip" uuids:dashboards)"$'\n'
  done
  # The import is additive, so a dashboard the bundle no longer ships has to be
  # retired explicitly — see retire_dashboards() and retired_dashboards.txt.
  retire_dashboards "$RETIRED_LIST" || rc=1
  # ...and so are its chart LINKS: the importer never removes a dashboard_slices
  # row, and a linked-but-unplaced chart still renders as a tile. Only worth
  # doing when this run's import actually landed the layouts being reconciled.
  if [[ "$imported" == "1" ]]; then
    reconcile_dashboard_links "$dash_pairs" || rc=1
    # ...and neither is a chart ROW the import displaced. A chart has no slug to
    # converge on — import_chart() matches by uuid alone — so the generation the
    # scripted seed built before the import is a second row per chart name next
    # to the one the layout now places. The layout's is the one that stands for a
    # dashboard the bundle ships, so the one it displaced is deleted here; see
    # prune_superseded_charts() for the predicate and why it cannot touch a chart
    # another dashboard uses.
    prune_superseded_charts "$dash_pairs" || rc=1
  fi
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
  printf "%-20s %-38s %-20s\n" "Dockhand"       "http://${ip}:3000"       "no auth (disabled)"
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
  echo "  3. The bundled dashboard import defers until the marts exist (it is"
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
  # Service console + source-database credentials (t_8bfb10c8). Distinct values,
  # never the shared session secret: see fill_env's token list.
  AIRFLOW_ADMIN_PW=$(generate_password)
  SUPERSET_ADMIN_PW=$(generate_password)
  VERISIM_DB_PW=$(generate_password)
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
  # The minio/mc images exist in no public registry, so this is the one value a
  # fresh install genuinely cannot work without. It cannot be detected either — it
  # is a hostname in the estate's own DNS, not a property of this machine — so it is
  # asked for. See the YOUR_INTERNAL_REGISTRY entry in fill_env()'s header.
  #
  # Left blank it is NOT a problem for an upgrade (pull_policy: missing means a host
  # holding the bytes never contacts a registry); it matters only for a host that
  # must pull. Say so rather than blocking: a non-interactive install must still run.
  INTERNAL_REGISTRY="${INTERNAL_REGISTRY:-}"
  if [[ -z "$INTERNAL_REGISTRY" ]]; then
    log "Asking for the internal registry host (needed only to PULL minio/mc)..."
    printf 'Internal container registry host (blank to skip): ' >&2
    read -r INTERNAL_REGISTRY || INTERNAL_REGISTRY=""
  fi
  if [[ -n "$INTERNAL_REGISTRY" ]]; then
    log "Internal registry: ${INTERNAL_REGISTRY}"
  else
    warn "No internal registry set. minio will render registry.invalid and cannot be"
    warn "  PULLED on a fresh host. A host that already holds the image is unaffected."
    warn "  Re-run with INTERNAL_REGISTRY=<host> or set MINIO_REGISTRY in global.env."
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
  patch_global_secret CB_ADMIN_PASSWORD   "$(generate_cb_admin_password)"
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

  # --- Auto-import Superset dashboards (background) ------------------------
  # superset init takes 20-40 min on first run, so the wait runs in the
  # background. install.sh exits after printing the service table; the import
  # completes on its own and logs to SUPERSET_LOG.
  #
  # The import is gated on the marts (see superset_dashboards) and normally
  # DEFERS here: the first `transform` is an Airflow run away — the operator has
  # not even triggered the DAG yet — so importing the bundle now would land its
  # charts with no tables behind them. Deferred is not a failure and this
  # background job cannot carry the install's exit status; the verdict belongs
  # to `--dashboards-only`, the re-run the deferral names.
  local SUPERSET_LOG=/tmp/superset-import.log
  (
    if wait_for_superset; then
      if superset_dashboards; then
        log "Dashboard import complete."
      else
        warn "Dashboard import INCOMPLETE — see the report above."
        warn "  re-run once the marts exist: bash ${INSTALL_DIR}/install.sh --dashboards-only"
      fi
    fi
  ) >> "$SUPERSET_LOG" 2>&1 &
  log "Superset dashboard import running in background — tail $SUPERSET_LOG to monitor"

  # --- Done ----------------------------------------------------------------
  print_services "$IP"
}

# ============================================================
# --dashboards-only — re-run just the bundled-dashboard import against an
# already-installed host (no clone, no start.sh, no prompts). This is the
# re-run the deferred message points at, and it is where the import's verdict
# decides an exit status: `err` (exit 1) when the import ran and left Superset
# incomplete, `DASH_STRICT=0` to downgrade that to a warning. Idempotent
# (overwrite=true), so it is safe to repeat.
#
# install.sh has no state file and no machine claim to fold the verdict into —
# and the install path's import runs in a background subshell, so the install's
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
