#!/usr/bin/env bash
# =============================================================================
# check-edw-credential.sh — does POSTGRES_PASSWORD in global.env actually open the
# EDW? And do the two available readings of that line agree?
#
# RUNS ON THE SLOT, against the slot's own global.env and its own postgres
# container. Called by start.sh right after `wait_for_postgres` succeeds, so a boot
# cannot report success while the advertised EDW credential is unusable.
#
# WHY THIS EXISTS (kanban t_f96d2f11)
#
# For a year global.env carried these two lines as:
#
#     POSTGRES_USER=postgres           # ${POSTGRES_USER} - Shared EDW superuser
#     POSTGRES_PASSWORD=postgres       # ${POSTGRES_PASSWORD} - Shared EDW password
#
# The value was `postgres` and that was correct everywhere — the initialized
# database, every service .env, the dbt profile — because compose's ${VAR}
# interpolation strips a trailing ` # comment`. But that is ONE reading of the
# line. The other reading is docker's env-FILE reading, which takes everything
# after `=` literally, `#` included: `docker run --env-file`, `env_file:`, and any
# `grep '^KEY=' | cut -d= -f2` consumer. Measured on test/107 (2026-11-15):
#
#     docker run --env-file global.env -> POSTGRES_PASSWORD len=59 contains '#'
#       -> pq: password authentication failed for user "postgres"
#     comment-stripped                -> POSTGRES_PASSWORD len=8 ("postgres")
#       -> select 1 -> 1
#
# So the file said the right thing and handed one class of consumer a 59-byte
# wrong thing, silently, for as long as the comment had been there. The monitoring
# pane's postgres exporter was that consumer: it built DATA_SOURCE_NAME from
# global.env, failed, and was "fixed" by reading the credential out of a dbt
# profile inside the airflow worker instead — which is how the working value came
# to look like it lived somewhere else.
#
# Two assertions, in this order, because they fail for different reasons:
#
#   1. UNAMBIGUOUS (offline, no database needed). The literal reading of
#      POSTGRES_USER / POSTGRES_PASSWORD must equal the comment-stripped reading.
#      When they differ the file means two things, and which one a service gets is
#      decided by which library it happens to use. This is the check that would
#      have caught the original defect, and it catches it again if someone adds a
#      helpful trailing comment back.
#   2. AUTHENTICATES (online). Connect once, as the superuser, with the credential
#      read LITERALLY — i.e. the way the consumer that broke reads it. A wrong
#      password, a rotated-but-not-synced password, or a stale value fails here
#      and names the key.
#
# The password is never printed: every report line gives len=<n> sha256=<16 hex>,
# the convention test-secret-defaults.sh uses, because these bytes are a live
# superuser credential and this output lands in boot logs and cards.
#
# usage: bash scripts/check-edw-credential.sh [options]
#   --env-file PATH   env file to read (default: <repo>/global.env)
#   --container NAME  container that has psql (default: postgres)
#   --db NAME         database to open (default: grocery)
#   --parse-only      assertion 1 only; never talks to docker (safe without a stack)
#   --quiet           print nothing on success
#   --help
# exit 0 = the credential in the env file is unambiguous AND opens the database
# exit 1 = it does not (the message names POSTGRES_PASSWORD / POSTGRES_USER)
# exit 2 = bad usage, unreadable env file, or no server to ask
# =============================================================================
set -uo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SELF_DIR/.." && pwd)"

ENV_FILE="$ROOT/global.env"
CONTAINER="postgres"
DB="grocery"
PARSE_ONLY=false
QUIET=false

usage() { sed -n '/^# usage:/,/^# exit 2/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
    case "$1" in
        --env-file)  ENV_FILE="${2:?--env-file needs a path}"; shift 2 ;;
        --container) CONTAINER="${2:?--container needs a name}"; shift 2 ;;
        --db)        DB="${2:?--db needs a name}"; shift 2 ;;
        --parse-only) PARSE_ONLY=true; shift ;;
        --quiet)     QUIET=true; shift ;;
        --help|-h)   usage; exit 0 ;;
        *) echo "check-edw-credential: unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

say() { $QUIET || echo "$@"; }
fail() { echo "$@" >&2; }

# --- readers -----------------------------------------------------------------
#
# read_literal KEY FILE — docker's env-FILE semantics: everything after the first
# `=`, verbatim, trailing whitespace and `#` included. This is the reading that
# broke, so it is the one the connectivity assertion uses.
read_literal() {
    sed -n "s/^$1=//p" "$2" 2>/dev/null | head -1
}

# read_compose KEY FILE — what compose's ${VAR} interpolation and
# global-env-sync.py see: the same line with a trailing ` # comment` and the
# surrounding whitespace / matching quotes removed.
read_compose() {
    read_literal "$1" "$2" \
        | sed 's/[[:space:]]#.*$//' \
        | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//' \
        | sed -E 's/^"(.*)"$/\1/; s/^'"'"'(.*)'"'"'$/\1/'
}

# fingerprint VALUE — len + a 16-hex-char digest. Never the value.
fingerprint() {
    printf 'len=%s sha256=%s' "${#1}" "$(printf '%s' "$1" | sha256sum | cut -c1-16)"
}

# names_hash VALUE — does the literal reading carry the comment marker?
has_hash() { case "$1" in *'#'*) echo yes ;; *) echo no ;; esac; }

# --- assertion 0: the file is there and says something -----------------------
if [ ! -f "$ENV_FILE" ]; then
    fail "EDW CREDENTIAL: FAIL — no env file at $ENV_FILE"
    exit 2
fi

U_LIT="$(read_literal POSTGRES_USER "$ENV_FILE")"
U_RAW="$(read_compose POSTGRES_USER "$ENV_FILE")"
P_LIT="$(read_literal POSTGRES_PASSWORD "$ENV_FILE")"
P_RAW="$(read_compose POSTGRES_PASSWORD "$ENV_FILE")"

MISSING=""
[ -z "$U_RAW" ] && MISSING="$MISSING POSTGRES_USER"
[ -z "$P_RAW" ] && MISSING="$MISSING POSTGRES_PASSWORD"
if [ -n "$MISSING" ]; then
    fail "EDW CREDENTIAL: FAIL — $ENV_FILE does not set:$MISSING"
    fail "  The EDW superuser credential is read from these two keys. Add them (see docs/edw-credential.md)."
    exit 1
fi

# --- assertion 1: one line, one meaning -------------------------------------
# Which key is ambiguous, and why, is worth separating: a comment on the line is
# the historical shape and has a specific fix, while a quoted value is a different
# mistake. Both mean "two consumers disagree about this file".
AMBIGUOUS=""
for key in POSTGRES_USER POSTGRES_PASSWORD; do
    case "$key" in
        POSTGRES_USER)     lit="$U_LIT"; raw="$U_RAW" ;;
        POSTGRES_PASSWORD) lit="$P_LIT"; raw="$P_RAW" ;;
    esac
    [ "$lit" = "$raw" ] && continue
    AMBIGUOUS="$AMBIGUOUS $key"
    fail "EDW CREDENTIAL: FAIL — $key is read TWO WAYS from $ENV_FILE"
    fail "  read literally (docker --env-file, env_file:, grep|cut): $(fingerprint "$lit") contains_#=$(has_hash "$lit")"
    fail "  read by compose (trailing comment stripped):             $(fingerprint "$raw")"
    case "$lit" in
        *'#'*)
            fail "  Cause: the line carries a trailing comment. Docker's env-file parser takes"
            fail "         it as part of the value; compose strips it. A consumer using the first"
            fail "         reading sends a value that ends in \" - ...\" and fails."
            fail "         Fix: move the comment to its own line above the key. Keep the value a"
            fail "         bare token — no trailing spaces, no quotes."
            ;;
        *)
            fail "  Cause: the value contains whitespace or quotes that the two parsers disagree"
            fail "         about. Fix: write the value as a bare token on its own line."
            ;;
    esac
done
if [ -n "$AMBIGUOUS" ]; then
    exit 1
fi

if $PARSE_ONLY; then
    say "EDW credential: $ENV_FILE is unambiguous (POSTGRES_USER/POSTGRES_PASSWORD read the same by compose and by a literal env-file parser)"
    exit 0
fi

# --- assertion 2: it opens the database -------------------------------------
# PGPASSWORD is passed by NAME (`-e PGPASSWORD`, no value) so docker copies it from
# this process's environment: the password never appears in an argv that `ps` on
# the host would show. The connection is TCP + sslmode=require because the EDW's
# pg_hba is hostssl-only — a unix-socket probe would take the `local … trust` rule
# and prove nothing about the credential.
if ! docker inspect -f '{{.State.Running}}' "$CONTAINER" >/dev/null 2>&1; then
    fail "EDW CREDENTIAL: CANNOT ASSERT — container '$CONTAINER' is not present"
    fail "  (this check runs after postgres is up; with --parse-only it needs no stack)"
    exit 2
fi
if [ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null)" != "true" ]; then
    fail "EDW CREDENTIAL: CANNOT ASSERT — container '$CONTAINER' is not running"
    exit 2
fi

SQL_OUT="$(PGPASSWORD="$P_LIT" docker exec -e PGPASSWORD "$CONTAINER" \
            psql "host=127.0.0.1 dbname=$DB user=$U_LIT sslmode=require" \
                 -tAc 'select 1' 2>&1)"
RC=$?

if [ "$RC" = 0 ] && [ "$(printf '%s' "$SQL_OUT" | tr -d ' \r\n')" = "1" ]; then
    say "EDW credential: POSTGRES_PASSWORD opens \"$DB\" as \"$U_LIT\" on $CONTAINER ($(fingerprint "$P_LIT"))"
    exit 0
fi

# Name the key the SERVER is complaining about, not just "it failed": the two keys
# have different repairs (one is a rotation, the other is a name), and the operator
# reading a failed boot has this line and nothing else.
KEY="POSTGRES_PASSWORD"
case "$SQL_OUT" in
    *"role \"$U_LIT\" does not exist"*|*"role \"$U_LIT\" is not permitted"*) KEY="POSTGRES_USER" ;;
    *"no pg_hba.conf entry"*) KEY="(neither — pg_hba refuses this client, not a credential problem)" ;;
esac

fail "EDW CREDENTIAL: FAIL — $KEY does not open database \"$DB\" on $CONTAINER"
fail "  key:     $KEY  in $ENV_FILE"
fail "  value:   POSTGRES_USER $(fingerprint "$U_LIT")   POSTGRES_PASSWORD $(fingerprint "$P_LIT")"
fail "  psql:    $(printf '%s' "$SQL_OUT" | tail -2 | tr '\n' ' ')"
fail "  The database's pg_authid is the source of truth at runtime; global.env must agree"
fail "  with it. To repair, see docs/edw-credential.md — rotate deliberately (ALTER USER"
fail "  first, then global.env, then global-env-sync.py, then restart the consumers), or"
fail "  restore the value the database already holds. Do NOT just edit this file."
exit 1
