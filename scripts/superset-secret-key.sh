#!/usr/bin/env bash
# =============================================================================
# superset-secret-key.sh — make SUPERSET_SECRET_KEY rotation non-destructive
#
# THE FAILURE THIS EXISTS FOR (kanban t_002d0cd4, from t_afa0c93e)
#
# Superset encrypts every connection password it stores (`dbs.password`,
# `dbs.encrypted_extra`, `dbs.server_cert` in the `superset` metadata DB) with
# SECRET_KEY. The ciphertext does NOT move when the key does, so a rotation
# leaves every stored connection unreadable — and the failure is quiet:
# login works, /health is green, /api/v1/dashboard/ answers 200, while
# /api/v1/database/ and every POST /api/v1/chart/data 500 with
# `ValueError: Invalid decryption key`. On dev/106 that ran for days.
#
# How a rotation happens without anyone asking for one: `global.env` is
# TRACKED and ships `SUPERSET_SECRET_KEY=GENERATE_ME_SECRET`. Any tree reset
# restores the sentinel, and the next install.sh / generate-secrets.sh writes a
# fresh key — while the metadata DB lives in the postgres stack and survives
# the reset. Both callers now hand the rotation to this script.
#
# WHAT THIS SCRIPT GUARANTEES
#
#   capture  records, before anything is overwritten, every key that might be
#            the one the stored ciphertext was written under: global.env's own
#            value, superset/.env (what the container was last started from),
#            the running container's env, and every superset/.env.bak-* (.env
#            backups are how the 106 repair found the lost key). Keys go into a
#            site-local key ring under _conf/ — never the repo, never a log;
#            only sha256 prefixes are ever printed.
#
#   guard    refuses a rotation that would orphan ciphertext with no recorded
#            key to re-encrypt it with (exit 3). Silence is the thing that cost
#            days; a refusal is cheap.
#
#   finish   re-encrypts to the live key now, if Superset is up: recreate the
#            container so it actually runs the new key (a container's env is
#            fixed at creation, so a restart alone is NOT enough), wait for
#            health, then run Superset's own `superset re-encrypt-secrets
#            --previous_secret_key` once per recorded key. That command skips
#            rows the current key already opens and runs in one transaction, so
#            repeating it is safe. Then it verifies by decrypting every stored
#            connection in-app — a pass/fail answer, not a log line to read.
#            If Superset is down it writes a pending marker instead of guessing.
#
#   drain    completes a deferred re-encryption. start.sh calls it right after
#            the superset stack comes up, so the "rotate while the stack is
#            down" path is repaired before the stack takes traffic.
#
#   verify   decrypts every stored connection secret under the live key.
#   status   read-only report. Hashes only — never a key value.
#
# WHY THE OLD KEY IS ON THE COMMAND LINE
#
# `superset re-encrypt-secrets` accepts the previous key only as an argument or
# as config (`PREVIOUS_SECRET_KEY`), and it does not read stdin. Writing the key
# into a config file inside the container would persist it to disk; the argument
# is transient and lands in the container's own process table. That is the
# documented recipe (global.env, "Secrets"), so this script keeps it.
#
# usage: bash scripts/superset-secret-key.sh <command> [options]
#   capture | record | guard | finish | drain | verify | status | keys
# env:   STACKS          repo root (default: the parent of this script)
#        DOCKER_CMD      docker binary (default: docker) — the test seam
#        POSTGRES_USER   metadata-DB user (default: global.env, then postgres)
#        SUPERSET_ROTATE_AT_REST_KEYS=1   let guard allow an orphaning rotation
# exit:  0 ok | 1 an operation failed | 2 usage/bad state | 3 guard refused
# =============================================================================
set -uo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SELF_REL="scripts/superset-secret-key.sh"
STACKS="${STACKS:-$(cd "$SELF_DIR/.." && pwd)}"
GLOBAL_ENV="$STACKS/global.env"
SUPERSET_DIR="$STACKS/superset"
SUPERSET_COMPOSE="$SUPERSET_DIR/compose.yaml"
CONTAINER="${SUPERSET_CONTAINER:-superset}"
PG_CONTAINER="${PG_CONTAINER:-postgres}"
META_DB="${SUPERSET_META_DB:-superset}"
KEYRING_MAX="${SUPERSET_KEYRING_MAX:-12}"
HEALTH_TIMEOUT_S="${SUPERSET_HEALTH_TIMEOUT_S:-300}"
DOCKER_CMD="${DOCKER_CMD:-docker}"
ROTATE_ANYWAY="${SUPERSET_ROTATE_AT_REST_KEYS:-0}"

if [ -t 1 ]; then
  bold=$(tput bold); green=$(tput setaf 2); yellow=$(tput setaf 3)
  red=$(tput setaf 1); reset=$(tput sgr0)
else
  bold=; green=; yellow=; red=; reset=
fi
say()  { echo "  $*"; }
ok()   { echo "  ${green}✓${reset} $*"; }
warn() { echo "  ${yellow}⚠${reset} $*" >&2; }
err()  { echo "  ${red}✗${reset} $*" >&2; }

# --- env helpers (keep in step with generate-secrets.sh / install.sh) --------

# env_value FILE KEY — first value of KEY in FILE, inline comment stripped.
# awk, not `sed | head`: a SIGPIPE from head trips `set -o pipefail`.
env_value() {
  [ -f "$1" ] || return 0
  awk -v k="$2" '
    index($0, k "=") == 1 {
      v = substr($0, length(k) + 2)
      sub(/[ \t]*#.*$/, "", v)
      gsub(/^[ \t]+|[ \t]+$/, "", v)
      print v
      exit
    }' "$1"
}

# is_placeholder VALUE — empty, GENERATE_ME_*/YOUR_*, or a shipped key-shaped
# default (base64 decodes to data-lab-shipped-default-key-00N). Same vocabulary
# as generate-secrets.sh::is_missing()+is_shipped_default_key(); a value this
# does not recognise as a placeholder is a real key and is never discarded.
is_placeholder() {
  local val="$1" decoded
  [ -z "$val" ] && return 0
  case "$val" in GENERATE_ME_*|YOUR_*) return 0 ;; esac
  decoded="$(printf '%s' "$val" | tr '_-' '/+' | base64 -d 2>/dev/null)" || return 1
  case "$decoded" in data-lab-shipped-default-key-*) return 0 ;; esac
  return 1
}

sha12() { printf '%s' "$1" | sha256sum | cut -c1-12; }

live_key() { env_value "$GLOBAL_ENV" SUPERSET_SECRET_KEY; }

pg_user() {
  local u; u="$(env_value "$GLOBAL_ENV" POSTGRES_USER)"
  if [ -z "$u" ] || is_placeholder "$u"; then u=postgres; fi
  printf '%s' "$u"
}

# --- the key ring ------------------------------------------------------------
# A site-local record of keys this slot has held. It is the only thing that
# makes a rotation recoverable AFTER the fact: by the time a reset has restored
# the sentinel, the key the ciphertext was written under exists nowhere else
# (on dev/106 it survived only in an ad-hoc .env.bak). Living under _conf/ is
# deliberate — _conf/ is gitignored, survives a tree refresh, and is wiped by
# `init.sh --wipe` only together with the postgres data it protects.

conf_dir() {
  local c; c="$(env_value "$GLOBAL_ENV" CONF)"
  if [ -z "$c" ] || is_placeholder "$c"; then c="$STACKS/_conf"; fi
  printf '%s' "$c"
}
secrets_dir()  { printf '%s' "$(conf_dir)/secrets"; }
keyring_path() { printf '%s' "$(secrets_dir)/superset-secret-keyring"; }
pending_path() { printf '%s' "$(secrets_dir)/superset-secret-reencrypt-pending"; }

ensure_secrets_dir() {
  local d; d="$(secrets_dir)"
  [ -d "$d" ] || mkdir -p "$d" || return 1
  chmod 700 "$d" 2>/dev/null || true
}

# keyring_list — recorded keys, one per line, oldest first (values! callers must
# never print them).
keyring_list() {
  local f; f="$(keyring_path)"
  [ -f "$f" ] || return 0
  grep -v '^[[:space:]]*\(#\|$\)' "$f" 2>/dev/null || true
}

keyring_size() {
  local f n; f="$(keyring_path)"
  [ -f "$f" ] || { printf '0'; return 0; }
  n="$(grep -c '[^[:space:]]' "$f" 2>/dev/null)" || n=0
  printf '%s' "${n:-0}"
}

keyring_trim() {
  local f n
  f="$(keyring_path)"; [ -f "$f" ] || return 0
  n="$(keyring_size)"
  if [ "${n:-0}" -gt "$KEYRING_MAX" ]; then
    tail -n "$KEYRING_MAX" "$f" > "$f.tmp" && chmod 600 "$f.tmp" && mv "$f.tmp" "$f"
    warn "key ring trimmed to the last $KEYRING_MAX keys (older ones dropped)"
  fi
}

# keyring_add VALUE SOURCE — 0 recorded, 1 already there, 2 not a real key.
keyring_add() {
  local v="$1" src="$2" f
  if [ -z "$v" ] || is_placeholder "$v"; then return 2; fi
  f="$(keyring_path)"
  ensure_secrets_dir || return 2
  if [ -f "$f" ] && grep -Fxq -- "$v" "$f" 2>/dev/null; then
    say "already recorded  sha=$(sha12 "$v")  ($src)"
    return 1
  fi
  [ -f "$f" ] || : > "$f"
  chmod 600 "$f" 2>/dev/null || true
  printf '%s\n' "$v" >> "$f"
  say "recorded         sha=$(sha12 "$v")  ($src)"
  keyring_trim
  return 0
}

# --- docker probes -----------------------------------------------------------
# Every one of these may be unavailable (a clone with no stack, a CI box). Each
# returns "unknown", never a fabricated answer: guard only refuses on evidence.

has_docker() { command -v "$DOCKER_CMD" >/dev/null 2>&1; }

container_running() {   # container_running NAME
  has_docker || return 1
  [ "$("$DOCKER_CMD" inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = "true" ]
}

container_env_key() {
  "$DOCKER_CMD" exec "$CONTAINER" printenv SUPERSET_SECRET_KEY 2>/dev/null | tr -d '\r\n'
}

# ciphertext_state — prints the number of rows holding encrypted secrets.
#   0 → that count (rows exist)   1 → no encrypted row   2 → cannot tell
ciphertext_state() {
  local n
  has_docker || { printf ''; return 2; }
  container_running "$PG_CONTAINER" || { printf ''; return 2; }
  n="$("$DOCKER_CMD" exec "$PG_CONTAINER" psql -U "$(pg_user)" -d "$META_DB" -tAc \
        "select count(*) from dbs where password is not null or encrypted_extra is not null or server_cert is not null" \
        2>/dev/null | tr -d ' \r\n')"
  case "$n" in
    ''|*[!0-9]*) printf ''; return 2 ;;
    0)           printf '0'; return 1 ;;
    *)           printf '%s' "$n"; return 0 ;;
  esac
}

# --- capture -----------------------------------------------------------------
cmd_capture() {
  local f
  say "capturing SUPERSET_SECRET_KEY candidates into $(keyring_path)"
  keyring_add "$(env_value "$GLOBAL_ENV" SUPERSET_SECRET_KEY)" "global.env" || true
  # superset/.env is what the container was last created from — the closest
  # thing to "the key the ciphertext was written under" when nothing else exists.
  if [ -f "$SUPERSET_DIR/.env" ]; then
    keyring_add "$(env_value "$SUPERSET_DIR/.env" SUPERSET_SECRET_KEY)" "superset/.env" || true
  fi
  # The running container is authoritative for what it decrypts with right now.
  if container_running "$CONTAINER"; then
    keyring_add "$(container_env_key)" "running container" || true
  fi
  # Rotated-away .env files. Newest first; on dev/106 this is where the lost
  # 2026-10-01 key was found after two rotations had already overwritten .env.
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    keyring_add "$(env_value "$f" SUPERSET_SECRET_KEY)" "${f#"$STACKS"/}" || true
  done < <(ls -1t "$SUPERSET_DIR"/.env.bak-* 2>/dev/null || true)
  say "key ring: $(keyring_size) key(s)"
  return 0
}

# --- record ------------------------------------------------------------------
# Take a key from stdin (one line, inline comment stripped) and put it in the
# key ring. This is how a key recovered from anywhere capture does not look
# (a backup tarball, an operator's notes) gets in without being echoed, written
# to a temp file, or pasted onto a command line.
cmd_record() {
  local k
  k="$(awk 'NR==1 { sub(/[ \t]*#.*$/, ""); gsub(/^[ \t]+|[ \t]+$/, ""); print; exit }')"
  if [ -z "$k" ] || is_placeholder "$k"; then
    err "record: stdin does not hold a usable key (empty, or a placeholder)"
    return 2
  fi
  keyring_add "$k" "recorded from stdin" || true
  say "key ring: $(keyring_size) key(s)"
}

# --- guard -------------------------------------------------------------------
cmd_guard() {
  local n rc
  # Self-contained on purpose: recording the candidates is a precondition for the
  # decision below, and a caller that forgets it would be refused for the wrong
  # reason. capture is idempotent, so the shipped "capture then guard" order is
  # unaffected.
  cmd_capture >/dev/null 2>&1 || true
  # Nothing is being replaced when global.env already holds a real key: there is
  # no rotation to guard, whatever the metadata DB contains. Keeps this callable
  # unconditionally without turning a healthy slot into a refusal.
  if ! is_placeholder "$(live_key)"; then
    ok "global.env holds a per-host SUPERSET_SECRET_KEY — no rotation in progress"
    return 0
  fi
  n="$(ciphertext_state)"; rc=$?
  if [ "$rc" = 2 ]; then
    warn "cannot tell whether the metadata DB holds encrypted connection secrets"
    warn "  (docker/psql unavailable) — the rotation is allowed, but nothing here"
    warn "  can prove it is safe on this host"
    return 0
  fi
  if [ "$rc" = 1 ]; then
    ok "metadata DB holds no encrypted connection secrets — rotation is safe"
    return 0
  fi
  say "metadata DB: $n row(s) hold encrypted connection secrets"
  if [ "$(keyring_size)" -gt 0 ]; then
    ok "key ring holds $(keyring_size) candidate key(s) — the rotation will re-encrypt"
    return 0
  fi
  if [ "$ROTATE_ANYWAY" = "1" ]; then
    warn "SUPERSET_ROTATE_AT_REST_KEYS=1: rotating with no key to re-encrypt with."
    warn "  The $n stored connection secret(s) will be unreadable until the password"
    warn "  is re-entered (see global.env, Secrets)."
    return 0
  fi
  err "REFUSING to rotate SUPERSET_SECRET_KEY."
  err "  $n stored connection secret(s) exist and NO previous key is recorded, so"
  err "  rotating now would make every stored connection unreadable — silently:"
  err "  login and /health stay green while GET /api/v1/database/ 500s with"
  err "  'Invalid decryption key' and every chart fails (kanban t_afa0c93e)."
  err ""
  err "  Find the key the ciphertext was written under and record it first."
  err "  A superset/.env.bak-* file is captured automatically; any other source:"
  err "    sed -n 's/^SUPERSET_SECRET_KEY=//p' <file> | bash $SELF_REL record"
  err "  …then re-run the rotation."
  err ""
  err "  If it is gone, re-enter the connection instead of rotating (this keeps"
  err "  the credential working and does not disable encryption):"
  err "    docker exec $PG_CONTAINER psql -U $(pg_user) -d $META_DB -c \\"
  err "      \"update dbs set password = null, encrypted_extra = null where id = 1;\""
  err "    docker exec $CONTAINER sh -c 'superset set-database-uri -d Grocery \\"
  err "      -u \"postgresql+psycopg2://\$POSTGRES_USER:\$POSTGRES_PASSWORD@postgres:5432/grocery\"'"
  err ""
  err "  To rotate anyway, accepting that the stored password is lost:"
  err "    SUPERSET_ROTATE_AT_REST_KEYS=1 bash $SELF_REL guard"
  return 3
}

# --- re-encryption -----------------------------------------------------------
# reencrypt_with KEY — 0 ok, 1 that key opens nothing this key cannot, 2 hard fail.
# The CLI exits 1 with "probably an invalid previous secret key was provided"
# when, for some row, NEITHER the previous nor the current key decrypts. When
# the current key already opens every row the whole run is a no-op and exits 0
# (SecretsMigrator logs "nothing to do" per row), which is what makes repeated
# passes safe.
reencrypt_with() {
  local k="$1" out rc
  out="$("$DOCKER_CMD" exec "$CONTAINER" superset re-encrypt-secrets \
        --previous_secret_key "$k" 2>&1)"; rc=$?
  [ "$rc" = 0 ] && return 0
  case "$out" in
    *"invalid previous secret key"*) return 1 ;;
  esac
  printf '%s\n' "$out" | tail -n 6 | sed 's/^/        /' >&2
  return 2
}

cmd_reencrypt_all() {
  local live k rc tried=0 hit=0 hard=0
  live="$(live_key)"
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    [ "$k" = "$live" ] && continue
    tried=$((tried + 1))
    reencrypt_with "$k"; rc=$?
    case "$rc" in
      0) hit=$((hit + 1)); ok "re-encrypt pass sha=$(sha12 "$k") ok" ;;
      1) say "pass sha=$(sha12 "$k"): nothing to move (current key already opens those rows)" ;;
      *) hard=$((hard + 1)); err "re-encrypt pass sha=$(sha12 "$k") failed" ;;
    esac
  done < <(keyring_list)
  if [ "$tried" = 0 ]; then
    say "no recorded key other than the live one — nothing to re-encrypt"
  fi
  if [ "$hard" -gt 0 ]; then
    err "$hard re-encrypt pass(es) failed — see the output above"
    return 1
  fi
  say "passes: $tried attempted, $hit completed without error"
  return 0
}

cmd_verify() {
  local out rc
  if ! container_running "$CONTAINER"; then
    err "Superset container '$CONTAINER' is not running — cannot verify"
    return 1
  fi
  out="$("$DOCKER_CMD" exec -i "$CONTAINER" python - <<'PY' 2>&1
import sys
from superset.app import create_app
app = create_app()
with app.app_context():
    from superset import db
    from superset.models.core import Database
    rows = db.session.query(Database).all()
    bad = []
    for r in rows:
        try:
            _ = r.password
            _ = r.encrypted_extra
            _ = r.server_cert
        except Exception as exc:
            bad.append((getattr(r, "id", None), getattr(r, "database_name", "?"),
                        type(exc).__name__))
    print("VERIFY rows=%d bad=%d" % (len(rows), len(bad)))
    for b in bad:
        print("VERIFY FAIL id=%s name=%s err=%s" % b)
    sys.exit(1 if bad else 0)
PY
)"; rc=$?
  printf '%s\n' "$out" | grep '^VERIFY' | sed 's/^/  /'
  if [ "$rc" != 0 ]; then
    err "stored connection secrets do NOT decrypt under the live key"
    err "  Re-run: bash $SELF_REL status   (candidates are hashed, never printed)"
    err "  If no recorded key opens them, re-enter the connection (global.env, Secrets)."
    return 1
  fi
  ok "every stored connection secret decrypts under the live key"
  return 0
}

# --- container lifecycle -----------------------------------------------------
wait_healthy() {
  local deadline status spent=0
  deadline=$(( $(date +%s) + HEALTH_TIMEOUT_S ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    status="$("$DOCKER_CMD" inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$CONTAINER" 2>/dev/null)"
    case "$status" in
      healthy) ok "Superset healthy after ${spent}s"; return 0 ;;
      none)
        # No healthcheck declared: ask the endpoint the healthcheck would poll.
        if "$DOCKER_CMD" exec "$CONTAINER" curl -sf -o /dev/null http://localhost:8088/health 2>/dev/null; then
          ok "Superset answered /health after ${spent}s"; return 0
        fi ;;
      unhealthy) warn "Superset reported unhealthy after ${spent}s — still waiting" ;;
    esac
    printf '.'; sleep 5; spent=$((spent + 5))
  done
  printf '\n'
  err "Superset did not become healthy within ${HEALTH_TIMEOUT_S}s"
  return 1
}

# A running container's environment is fixed at creation time. `docker restart`
# re-reads compose files? No — not even that: it restarts the same container with
# the same env. Only a recreate picks up the new key, which is why this is not a
# restart. Superset is recreated alone; superset-init (a completed one-shot) is
# left as it is.
recreate_and_wait() {
  [ -f "$SUPERSET_COMPOSE" ] || { err "no $SUPERSET_COMPOSE — cannot recreate the container"; return 1; }
  say "recreating '$CONTAINER' so it runs the new key"
  if ! "$DOCKER_CMD" compose -f "$SUPERSET_COMPOSE" up -d --force-recreate "$CONTAINER" >/dev/null 2>&1; then
    err "docker compose -f $SUPERSET_COMPOSE up -d --force-recreate $CONTAINER failed"
    return 1
  fi
  wait_healthy
}

write_pending() {
  local f; f="$(pending_path)"
  ensure_secrets_dir || return 1
  {
    printf '# written %s by %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$SELF_REL"
    printf '# the key ring holds the candidates; no key material is stored here\n'
    printf 'SUPERSET_SECRET_KEY_SHA=%s\n' "$(sha12 "$1")"
  } > "$f"
  chmod 600 "$f"
}

clear_pending() { rm -f "$(pending_path)"; }

advise_setup_rerun() {
  local st
  st="$("$DOCKER_CMD" inspect -f '{{.State.ExitCode}}' superset-setup 2>/dev/null)"
  case "$st" in ''|0) return 0 ;; esac
  warn "superset-setup last exited $st — a seed that the stale key blocked does not"
  warn "  repair itself. Re-run it once the marts it needs exist:"
  warn "    docker rm superset-setup && docker compose -f $SUPERSET_COMPOSE up -d --force-recreate superset-setup"
}

# --- finish / drain ----------------------------------------------------------
cmd_finish() {
  local live cur n rc
  live="$(live_key)"
  if [ -z "$live" ] || is_placeholder "$live"; then
    err "global.env has no real SUPERSET_SECRET_KEY — nothing to re-encrypt to"
    return 2
  fi
  # Nothing stored under the old key: a fresh clone (or a slot whose metadata DB
  # was just created) has no ciphertext to protect, so there is nothing to defer
  # and no marker to write. An unknown answer falls through to the safe path.
  n="$(ciphertext_state)"; rc=$?
  if [ "$rc" = 1 ]; then
    ok "no encrypted connection secrets are stored — nothing to re-encrypt"
    clear_pending
    return 0
  fi
  if ! container_running "$CONTAINER"; then
    write_pending "$live" || return 1
    warn "Superset is not running — re-encryption DEFERRED, not skipped."
    warn "  start.sh drains this right after the superset stack comes up; by hand:"
    warn "    bash $SELF_REL drain"
    return 0
  fi
  cur="$(container_env_key)"
  if [ "$cur" != "$live" ]; then
    say "container holds sha=$(sha12 "$cur"), global.env holds sha=$(sha12 "$live")"
    recreate_and_wait || return 1
  fi
  cmd_reencrypt_all || return 1
  cmd_verify || return 1
  clear_pending
  advise_setup_rerun
  return 0
}

cmd_drain() {
  local f live cur
  f="$(pending_path)"
  if [ ! -f "$f" ]; then
    say "no pending SUPERSET_SECRET_KEY re-encryption"
    return 0
  fi
  live="$(live_key)"
  if ! container_running "$CONTAINER"; then
    err "a re-encryption is pending but Superset is not running — start it first"
    err "  (bash start.sh), then: bash $SELF_REL drain"
    return 1
  fi
  cur="$(container_env_key)"
  if [ -n "$live" ] && [ "$cur" != "$live" ]; then
    err "the running Superset holds sha=$(sha12 "$cur") but global.env holds sha=$(sha12 "$live")"
    err "  the new key did not reach the container — recreate it, then re-run drain"
    return 1
  fi
  wait_healthy || return 1
  cmd_reencrypt_all || return 1
  cmd_verify || return 1
  rm -f "$f"
  ok "deferred re-encryption completed"
  advise_setup_rerun
  return 0
}

# --- status / keys -----------------------------------------------------------
cmd_status() {
  local n rc k
  echo "Superset at-rest key — $STACKS"
  say "global.env        sha=$(sha12 "$(live_key)")"
  say "superset/.env     sha=$(sha12 "$(env_value "$SUPERSET_DIR/.env" SUPERSET_SECRET_KEY)")"
  if container_running "$CONTAINER"; then
    say "container '$CONTAINER' sha=$(sha12 "$(container_env_key)")"
  else
    say "container '$CONTAINER' not running"
  fi
  say "key ring          $(keyring_size) key(s) in $(keyring_path)"
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    say "                  sha=$(sha12 "$k")"
  done < <(keyring_list)
  n="$(ciphertext_state)"; rc=$?
  case "$rc" in
    0) say "metadata db       $n row(s) hold encrypted connection secrets" ;;
    1) say "metadata db       no encrypted connection secrets" ;;
    *) say "metadata db       unknown (docker/psql unavailable, or no metadata DB yet)" ;;
  esac
  if [ -f "$(pending_path)" ]; then
    say "pending           YES — re-encryption deferred; bash $SELF_REL drain"
  else
    say "pending           no"
  fi
  return 0
}

cmd_keys() {
  local k
  while IFS= read -r k; do
    [ -n "$k" ] || continue
    printf 'sha=%s len=%s\n' "$(sha12 "$k")" "$(printf '%s' "$k" | wc -c | tr -d ' ')"
  done < <(keyring_list)
  return 0
}

# --- dispatch ----------------------------------------------------------------
CMD="${1:-}"
case "$CMD" in
  capture) shift; cmd_capture "$@" ;;
  record)  shift; cmd_record "$@" ;;
  guard)   shift; cmd_guard "$@" ;;
  finish)  shift; cmd_finish "$@" ;;
  drain)   shift; cmd_drain "$@" ;;
  verify)  shift; cmd_verify "$@" ;;
  status)  shift; cmd_status "$@" ;;
  keys)    shift; cmd_keys "$@" ;;
  -h|--help|help|"")
    awk 'NR == 1 { next }
         /^# =+$/ { n++; if (n == 2) exit; next }
         { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
    [ -n "$CMD" ] || exit 2
    ;;
  *)
    err "unknown command '$CMD'"
    err "usage: bash $SELF_REL <capture|record|guard|finish|drain|verify|status|keys>"
    exit 2 ;;
esac
