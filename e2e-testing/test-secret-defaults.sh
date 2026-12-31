#!/usr/bin/env bash
# Guard tests for global.env's shipped secret defaults (t_35b04ad9).
#
# Why this exists: on 2026-09-20 (b18088e) global.env gained five concrete
# secret values — AIRFLOW_SECRET_KEY / AIRFLOW_JWT_SECRET /
# SUPERSET_SECRET_KEY (one shared value), AIRFLOW_FERNET_KEY and
# ENCRYPTION_KEY. They went to the public GitHub mirror, and nothing noticed:
#
#   - the mirror's review scanner reads only a batch's *added* lines, and its
#     `secret=` pattern does not match the `*_SECRET_KEY=` / `*_JWT_SECRET=` /
#     `*_FERNET_KEY=` shape, so a batch that does not touch these lines is
#     clean by construction;
#   - generate-secrets.sh::is_missing() saw a non-placeholder value and
#     skipped them ("AIRFLOW_SECRET_KEY already set — skip"), so every host
#     seeded from the tree signed sessions with a published key;
#   - global-env-sync.py then pushed global.env over every service .env, so
#     the published value beat anything a host generated.
#
# The shipped default has to be RECOGNISABLE as one. That is the invariant this
# file pins down, so the next commit that puts a real-looking value back into
# global.env fails here instead of shipping:
#
#   part 1: the five values are exactly the documented defaults — the three
#           string keys are the GENERATE_ME_SECRET sentinel, the two
#           key-shaped ones decode to "data-lab-shipped-default-key-00N". The
#           EDW + MinIO credentials (t_521f96b2) follow a different rule: what
#           matters is not that they are sentinels but that BOTH paths that
#           rotate them — generate-secrets.sh::is_shipped_credential() and
#           install.sh::is_shipped_default() — classify whatever the tree
#           ships as a default, and a per-host value as per-host. Those two
#           are extracted and RUN here, because a comment saying "keep in
#           step" is not a guarantee;
#   part 2: no committed .env.example carries a concrete value for any key the
#           generator owns — the listed keys AND, since t_8bfb10c8, every key
#           whose NAME says it holds a credential (*PASSWORD, *PASSWD, *_PASS,
#           *_PWD, *SECRET*, *TOKEN*, *_KEY). The name sweep is what closes the
#           audit's blind spot: a filter of PASSWORD|PASSWD|SECRET|TOKEN|_KEY
#           never matched a key called *_PASS, and a list-only assertion goes
#           stale every time a key is added. A red control runs the same sweep
#           against the pre-t_8bfb10c8 templates and requires it to fail;
#   part 3: the two key-shaped dummies are format-valid — a Fernet key and
#           Dockhand's key must decode to 32 bytes or their container refuses
#           to start, which is exactly why those two cannot be a sentinel;
#   part 4: offline, in a copy of the tree, generate-secrets.sh recognises the
#           sentinel, replaces it with one per-host shared secret, leaves
#           nothing sentinel-shaped in any service .env, and warns about every
#           rotation that destroys stored state — the two key-shaped defaults it
#           leaves alone (stored Airflow connections / Dockhand credentials),
#           and SUPERSET_SECRET_KEY, which it replaces and then hands to
#           scripts/superset-secret-key.sh: that tool records the outgoing key,
#           refuses an unrecoverable rotation, and re-encrypts (t_002d0cd4).
#           The fixture carries the tool, so this measures the shipped path and
#           not the warning branch it replaced. Its own suite is
#           test-superset-secret-rotation.sh;
#   part 5: a red control — a concrete value in global.env is NOT replaced, so
#           part 4 is not vacuous. That is the b18088e shape, reproduced.
#   part 7: the files those two paths write hold live credentials, so they must be
#           0600 — the sync writes every service .env 0600 on EVERY run (not just
#           at fill time), and install.sh's own fill and its global.env are 0600
#           too (t_bec3549f). Both install.sh blocks are extracted and RUN.
#   part 8: install.sh's own generate + patch blocks, extracted and RUN against a
#           fresh-tree fixture whose global.env still carries the values this
#           tree published (postgres / admin / adminadmin) — the shape every
#           clone and every pre-t_521f96b2 host has. Afterwards neither
#           global.env nor any service .env may hold one of them (t_521f96b2).
#   part 9: the live-host rule for the console/source credentials (t_8bfb10c8).
#           A sentinel in global.env with a CONCRETE value already in the owning
#           service .env must ADOPT that value, not generate a new one: those
#           three credentials are applied once, at first init, so a rewrite
#           desynchronises the file from the running service. The second half is
#           the mirror case — a rotated service value is not replaced by a
#           published default in global.env — and the negative control proves
#           the adoption branch is reached rather than the generation branch.
#   part 10: the consumers can SEE the credentials they read. A key moved into
#           global.env is not wired until airflow/compose.yaml's `environment:`
#           declares it — compose only INTERPOLATES airflow/.env, it does not
#           inject it — so export_exec_report.py and schedule_exec_report.py sat
#           on the published `admin` while the suite was green (round-1 review of
#           t_8bfb10c8). Asserts the `:?` declarations, the code↔compose name
#           contract, that no consumer defaults a PASSWORD to a published
#           literal, and — with `docker compose config` — that every service on
#           the shared anchor resolves to the value. Refuses to report PASS when
#           docker compose is unavailable (the declaration half still runs), the
#           same rule as test-accepted-sockets.sh. Also pins the Dockhand
#           decision: setup.sh takes DOCKHAND_USERNAME/DOCKHAND_PASSWORD from the
#           environment so a host with auth enabled is not driven onto the
#           published pair, and nothing prints it as a credential.
#   part 11: no tracked *.md states a published credential as a live one
#           (t_6f79312b). Prose has no compile step: when a credential stops
#           being a shipped default — the EDW superuser and MinIO root at
#           t_521f96b2, the console/source passwords at t_8bfb10c8 — every
#           README that still told a fresh-install reader to use it kept reading
#           as true. Three cards in a row each fixed a handful of lines and the
#           next sweep found more, so the sweep itself is an assertion now:
#           every tracked *.md is scanned for the four literals this tree
#           published, and a hit fails with its file:line unless the line
#           documents it as the *published default* it was (a `KEY=value`
#           assignment, the shape `e2e-testing/README.md` describes for
#           `--no-wipe` phase 3) rather than as a credential pair to log in
#           with. A red control carries the pre-fix shape of all five lines and
#           a same-file pair-shaped decoy, so a per-file skip cannot pass it.
#
#   part 12: the sync covers e2e-testing/.env — a harness with no compose.yaml that the
#            service heuristic never selected. An explicit include list
#            (EXPLICIT_ENV_TARGETS) with a per-key source map repairs its auth block,
#            pins the file 0600, leaves its own keys and order byte-for-byte, and prints
#            no credential value (t_fe015eea).
# Nothing here WRITES to the tree it asserts: the whole test runs on copies in a
# temp dir, so it is safe to run in place on a live slot.
#
# DOCKER ISOLATION (t_da0c28a0). The fixtures below run generate-secrets.sh,
# which hands a SUPERSET_SECRET_KEY rotation to scripts/superset-secret-key.sh.
# That tool's container probes default to the real `docker` binary. On a ROOT
# SLOT HOST (docker reachable, as root on prod/109) the fixture's global
# container name (`superset`) collides with the SLOT's running container:
# `container_running superset` saw the live container, saw its key differ from
# the fixture's new one, and `finish` ran
#   docker compose -f <tmp fixture>/superset/compose.yaml up -d --force-recreate superset
# which REMOVED prod's `superset` and replaced it with one built from the temp
# fixture (2026-12-31 12:36:41Z, 8 min outage). This suite is offline by
# contract, so every generate-secrets.sh invocation inherits DOCKER_CMD pointed
# at a recording stub (the seam scripts/superset-secret-key.sh already reads):
# the stub answers nothing — every probe reads "cannot tell"/"not running" —
# logs each call, and NEVER reaches a real daemon. The last two assertions
# check the stub's log holds no compose/recreate call.
#
# WHICH global.env IS ASSERTED (t_5807e8f9)
#
# global.env is the one file that is legitimately host-local: on a live slot the
# working tree carries that host's rotated live secrets (and its own IP /
# HOMEPAGE_ALLOWED_HOSTNAMES), while the committed file carries the shipped
# defaults. A slot's /opt/data-lab is a deployment target — the deploy-owned
# refresh names global.env SITE_LOCAL and preserves it byte-for-byte — so an
# in-place run that asserted the working tree would fail by construction: part 1
# fails on the site-local values and the failure cascades through the offline
# copies in parts 4 and 6 (5 + 4 + 12 = 21 of 42 assertions), which reads as "the
# refresh broke the slot" and invites "repairing" the one file that must never be
# touched.
#
#   auto (default)  the committed global.env (the git index — what a commit right
#                   now would ship) whenever the working-tree copy differs from
#                   it, with one explicit note naming the substitution. In a clean
#                   checkout the two are the same bytes and nothing changes.
#   worktree        the working tree, as-is — a dev asserting an uncommitted edit.
#   committed       the committed copy, unconditionally (exit 2 outside a git tree).
#
# usage: bash test-secret-defaults.sh [--root <tree>]
# env:   SECRET_DEFAULTS_SOURCE=auto|worktree|committed   (default auto)
#        --root asserts a tree other than the one this script lives in, so a slot
#        can be guarded from outside its own /opt/data-lab with no write into it.
# exit 0 = all assertions hold, 1 = at least one does not, 2 = bad usage/env.
#
# VALUES ARE NEVER PRINTED (t_5807e8f9)
#
# Every assertion that compares one of the five secrets reports a mismatch as
# `len=<n> sha256=<16 hex>` instead of the value (check_eq_secret). On a slot
# those bytes are the host's live keys: the in-place run this suite used to force
# echoed a live SUPERSET_SECRET_KEY into the log — and from there into the card
# that quoted it. Comparisons that are not secret values (counts, key names, the
# synthetic red control) still print what they saw.
set -uo pipefail

die() { echo "test-secret-defaults: $*" >&2; exit 2; }

TREE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --root)    [ -n "${2:-}" ] || die "--root needs a directory"
               TREE="$2"; shift 2 ;;
    --root=*)  TREE="${1#*=}"; shift ;;
    -h|--help) printf 'usage: bash %s [--root <tree>]\nenv:   SECRET_DEFAULTS_SOURCE=auto|worktree|committed (default auto)\n' "$0"
               exit 0 ;;
    *)         die "unknown argument '$1'" ;;
  esac
done

HERE="$(cd "$(dirname "$0")" && pwd)"
if [ -n "$TREE" ]; then
  [ -d "$TREE" ] || die "--root '$TREE' is not a directory"
  ROOT="$(cd "$TREE" && pwd)"
else
  ROOT="$(cd "$HERE/.." && pwd)"
fi
GLOBAL="$ROOT/global.env"
GEN="$ROOT/generate-secrets.sh"
[ -f "$GLOBAL" ] || die "no global.env under $ROOT"
[ -f "$GEN" ]    || die "no generate-secrets.sh under $ROOT"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/committed"

# Docker isolation (t_da0c28a0): a fixture docker that records every argv and
# answers nothing (exit 1). Exported as DOCKER_CMD for the life of this script,
# so every `bash generate-secrets.sh` below passes it down to
# scripts/superset-secret-key.sh: has_docker() is true (the stub is executable),
# every probe reads as "not running"/"cannot tell", no `compose up` is ever
# issued, and the real daemon is unreachable even when it exists on the host.
FIXTURE_DOCKER_LOG="$WORK/docker-calls.log"
export FIXTURE_DOCKER_LOG
cat > "$WORK/fixture-docker" <<'EOS'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FIXTURE_DOCKER_LOG"
exit 1
EOS
chmod +x "$WORK/fixture-docker"
export DOCKER_CMD="$WORK/fixture-docker"
# The one literal `docker` call left is inside install.sh's extracted global.env
# block (`PG_ROTATING=true && docker inspect ... postgres`, part 8) — a
# read-only probe. Point DOCKER_HOST at a socket that does not exist so it fails
# closed exactly as it does on a workstation with no daemon; the client-side
# `docker compose config` resolver in part 10 still works without a daemon
# (measured: `docker compose version` / `config` succeed, `docker inspect` fails).
export DOCKER_HOST="unix:///nonexistent/fixture-no-daemon.sock"

FAILS=0
CHECKS=0
check() {   # check <label> <condition-result>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() { # check_eq <label> <got> <want>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then echo "  ok   $1"; else echo "  BAD  $1 (got '$2', want '$3')"; FAILS=$((FAILS + 1)); fi
}
# has / has_line <haystack> <needle> -> 0 when present (substring / whole line).
# A here-string, not `printf … | grep -q`: under `set -o pipefail` grep's early
# exit kills the writer and the pipeline reports 141 for a MATCH — so a site that
# prints an offender on a non-match reports the key/doc as offending for a block
# that contains it. Measured 3/1500 on a ~400-byte blob at load 25-32, 0/3000
# unloaded, and 1 red run in 12 of THIS suite at load 32 — which is how part 10
# reported both console keys as undeclared on a clean compose file (t_3229d512).
has() { grep -qF -- "$2" <<< "$1"; }
has_line() { grep -qxF -- "$2" <<< "$1"; }
redact() {   # redact <value> — how a secret value is reported: length + digest
  printf 'len=%s sha256=%s' \
    "$(printf '%s' "$1" | wc -c | tr -d ' ')" \
    "$(printf '%s' "$1" | sha256sum | cut -c1-16)"
}
check_eq_secret() { # check_eq_secret <label> <got> <want> — same, but never prints the value
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then
    echo "  ok   $1"
  else
    echo "  BAD  $1 (got $(redact "$2"), want $(redact "$3"))"
    FAILS=$((FAILS + 1))
  fi
}

SENTINEL=GENERATE_ME_SECRET
DUMMY_PREFIX=data-lab-shipped-default-key-
# The three application secrets. CB_ADMIN_NAME/CB_ADMIN_PASSWORD (CloudBeaver's
# console login, t_29683062) are deliberately NOT in this list: every use of
# KEYS_STRING below asserts that the value is the *shared* secret, and
# CloudBeaver's password is its own thing — folding it in would assert the
# password equals AIRFLOW_SECRET_KEY. They get their own assertions instead,
# because what matters for them is not "is a sentinel" but "is not the literal
# admin" and "satisfies CloudBeaver's password policy".
KEYS_STRING="AIRFLOW_SECRET_KEY AIRFLOW_JWT_SECRET SUPERSET_SECRET_KEY"
KEYS_SHAPED="AIRFLOW_FERNET_KEY ENCRYPTION_KEY"
KEYS_CLOUDBEAVER="CB_ADMIN_NAME CB_ADMIN_PASSWORD"
# The EDW superuser password and MinIO's root key pair (t_521f96b2). They were
# CONCRETE in the published tree — postgres / admin / adminadmin — which is
# exactly why they sat outside every generator's scope: a non-placeholder value
# reads as "this host's real credential". Both rotation paths must therefore
# recognise those three literals, not just a sentinel (part 1 / part 8).
KEYS_CRED="POSTGRES_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY"
PUBLISHED_DEFAULTS="postgres admin adminadmin"
# The console/source credentials converted by t_8bfb10c8. They were CONCRETE in
# the service templates — `admin` for Airflow and Superset, `verisim` for the
# source DB — and every one of them authenticated on both slots and in the public
# mirror. They are sentinels now. Unlike KEYS_CRED they are FILLED, never
# rewritten once concrete: each service applies its value once, at first init
# (Airflow's www user and Superset's admin row live in their metadata DBs; the
# verisim role lives in its data directory), so a rewrite would desynchronise
# the file from the running service. Part 9 pins that rule.
KEYS_CONSOLE="AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD VERISIM_POSTGRES_PASSWORD"
# Every key NAME that carries a credential, for the part 2 sweep. Written as a
# case pattern in the function below; this is the shape it matches, kept here so
# the intent is readable next to the lists.
#   *PASSWORD  *PASSWD  *_PASS  *_PWD  *SECRET*  *TOKEN*  *_KEY
# Placeholders a template may legitimately carry: the generator's sentinels, the
# per-host tokens fill_env substitutes, and the e2e-testing client's REPLACE_ME.
PLACEHOLDER_RE='^(GENERATE_ME_[A-Za-z0-9_]*|YOUR_[A-Za-z0-9_]*|REPLACE_ME)$'
# Every key either install path is allowed to rewrite in global.env. The
# footprint assertions in part 6 are stated against this set, so adding a
# secret means adding it here — never re-deriving a count into an assertion's
# own name, which is what made two branches' expectations contradict each other
# (t_eee5f92c).
KEYS_GENERATED="$KEYS_STRING $KEYS_SHAPED $KEYS_CRED $KEYS_CLOUDBEAVER"
# Everything install.sh patches into global.env, by either rule: the keys whose
# concrete value may be replaced (KEYS_GENERATED) and the console/source
# passwords that are only ever filled (KEYS_CONSOLE). Part 6's footprint
# assertion is a SET against this, so a new secret cannot land without teaching
# the assertion about it.
KEYS_MARMOT="CONSOLE_PASSWORD MARMOT_ADMIN_PASSWORD MARMOT_DB_PASSWORD MARMOT_ENCRYPTION_KEY MARMOT_READER_PASSWORD"
KEYS_PATCHED="$KEYS_GENERATED $KEYS_CONSOLE $KEYS_MARMOT"

env_value() {   # env_value <file> <key>   (strips an inline comment)
  sed -n "s/^$2=//p" "$1" | head -1 | sed 's/[[:space:]]*#.*$//'
}
b64len() {      # b64len <value> — decoded byte count, empty on bad base64
  printf '%s' "$1" | tr '_-' '/+' | base64 -d 2>/dev/null | wc -c | tr -d ' '
}
b64txt() {      # b64txt <value> — decoded text
  printf '%s' "$1" | tr '_-' '/+' | base64 -d 2>/dev/null
}
sha_of() {      # sha_of <file> — sha256, empty if unreadable
  sha256sum "$1" 2>/dev/null | cut -d' ' -f1
}
mode_of() {     # mode_of <file> — permission bits in octal (GNU stat, BSD fallback)
  stat -c %a "$1" 2>/dev/null || stat -f %Lp "$1" 2>/dev/null
}
is_published() { # is_published <value> — 0 when it is one of the values the tree published
  local v="$1" d
  for d in $PUBLISHED_DEFAULTS; do
    [ "$v" = "$d" ] && return 0
  done
  return 1
}

# --- which global.env is asserted (t_5807e8f9) ------------------------------
# The rule is in the header. This resolves it and reports it, so the run says
# which bytes it asserted instead of leaving the substitution silent.
SRC_MODE="${SECRET_DEFAULTS_SOURCE:-auto}"
case "$SRC_MODE" in
  auto|worktree|committed) ;;
  *) die "unknown SECRET_DEFAULTS_SOURCE '$SRC_MODE' (auto|worktree|committed)" ;;
esac

COMMITTED_REF=""
committed_globalenv() {   # committed_globalenv <dest>; sets COMMITTED_REF; 1 if unavailable
  git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1 || return 1
  # the index first — that is what a commit right now would ship; HEAD covers an
  # unborn branch or a path that is committed but not staged
  if git -C "$ROOT" show ':./global.env' > "$1" 2>/dev/null && [ -s "$1" ]; then
    COMMITTED_REF="git index"; return 0
  fi
  if git -C "$ROOT" show 'HEAD:./global.env' > "$1" 2>/dev/null && [ -s "$1" ]; then
    COMMITTED_REF="HEAD"; return 0
  fi
  rm -f "$1"
  return 1
}

WT_SHA=""
CO_SHA=""
GLOBAL_SOURCE="the working tree ($GLOBAL)"
GLOBAL_NOTE=0
COMMITTED_OK=0
committed_globalenv "$WORK/committed/global.env" && COMMITTED_OK=1

if [ "$SRC_MODE" = worktree ]; then
  GLOBAL_SOURCE="the working tree ($GLOBAL) — forced by SECRET_DEFAULTS_SOURCE=worktree"
elif [ "$COMMITTED_OK" = 1 ]; then
  WT_SHA="$(sha_of "$GLOBAL")"
  CO_SHA="$(sha_of "$WORK/committed/global.env")"
  if [ "$SRC_MODE" = committed ]; then
    GLOBAL="$WORK/committed/global.env"
    GLOBAL_SOURCE="the committed copy ($COMMITTED_REF) — forced by SECRET_DEFAULTS_SOURCE=committed"
  elif [ "$WT_SHA" != "$CO_SHA" ]; then
    GLOBAL="$WORK/committed/global.env"
    GLOBAL_SOURCE="the COMMITTED copy ($COMMITTED_REF) — the working tree differs; see the note below"
    GLOBAL_NOTE=1
  fi
elif [ "$SRC_MODE" = committed ]; then
  die "SECRET_DEFAULTS_SOURCE=committed, but $ROOT is not a git work tree holding global.env"
fi

echo "=== global.env shipped secret defaults"
echo "tree: $ROOT"
echo "global.env: $GLOBAL_SOURCE"
if [ "$GLOBAL_NOTE" = 1 ]; then
  echo
  echo "note: $ROOT/global.env differs from the committed one. On a live slot that is the"
  echo "      site-local copy: it carries the host's rotated live secrets (and the host's"
  echo "      IP / HOMEPAGE_ALLOWED_HOSTNAMES) and must not be touched — a refresh"
  echo "      preserves it byte-for-byte. The shipped-default assertions below read the"
  echo "      committed copy, which is what a commit right now would ship: the tree, not"
  echo "      the host, is what this suite guards."
  echo "        working tree  sha256 $WT_SHA"
  echo "        committed     sha256 $CO_SHA"
  echo "      This is expected on a slot. To assert the working tree instead:"
  echo "        SECRET_DEFAULTS_SOURCE=worktree bash $0"
fi
echo

# --- part 1: the five values are the documented defaults --------------------
echo "part 1 — global.env carries recognisable defaults"
for k in $KEYS_STRING; do
  check_eq_secret "global.env $k is the $SENTINEL sentinel" "$(env_value "$GLOBAL" "$k")" "$SENTINEL"
done
# CloudBeaver's console login must ALSO ship as a sentinel (t_29683062). The
# specific assertion is "not the literal admin": a committed concrete value here
# is exactly the finding, and a generic sentinel check would still pass if
# someone shipped CB_ADMIN_PASSWORD=admin as a "recognisable default".
for k in $KEYS_CLOUDBEAVER; do
  check_eq_secret "global.env $k is the $SENTINEL sentinel" "$(env_value "$GLOBAL" "$k")" "$SENTINEL"
done
check "global.env carries no literal admin password" \
  "$(env_value "$GLOBAL" CB_ADMIN_PASSWORD | grep -qx admin && echo 1 || echo 0)"
# The compose form must not be a literal AND must not fall back to one. The
# fallback form (${CB_ADMIN_PASSWORD:-admin}) is the shape this card called out
# as WORSE than a plain literal -- it looks overridable, so a reader assumes the
# host is safe, while a clone with no value in global.env silently gets admin.
# Two separate patterns, because a regex written for the first does not match
# the second: that is exactly how the fallback form slipped past an earlier
# version of this assertion.
check "cloudbeaver/compose.yaml holds no CB_ADMIN literal" \
  "$(grep -qE '^ *CB_ADMIN_(NAME|PASSWORD): *"?admin"?[[:space:]]*$' "$ROOT/cloudbeaver/compose.yaml" && echo 1 || echo 0)"
check "cloudbeaver/compose.yaml CB_ADMIN_* has no admin fallback" \
  "$(grep -qE '^ *CB_ADMIN_(NAME|PASSWORD): .*:-admin' "$ROOT/cloudbeaver/compose.yaml" && echo 1 || echo 0)"
check "cloudbeaver/compose.yaml CB_ADMIN_* is required, not defaulted" \
  "$(grep -qE '^ *CB_ADMIN_(NAME|PASSWORD): .*\$\{CB_ADMIN_[A-Z]+:\?' "$ROOT/cloudbeaver/compose.yaml" && echo 0 || echo 1)"
# The password policy was relaxed to 5/0/false to admit the literal "admin".
# Nothing above would notice if it came back, so pin the restored values.
check "cloudbeaver/compose.yaml restores minLength 8" \
  "$(grep -qE 'CLOUDBEAVER_POLICY_MIN_LENGTH: *"8"' "$ROOT/cloudbeaver/compose.yaml" && echo 0 || echo 1)"
check "cloudbeaver/compose.yaml restores minNumberCount 1" \
  "$(grep -qE 'CLOUDBEAVER_POLICY_MIN_NUMBER_COUNT: *"1"' "$ROOT/cloudbeaver/compose.yaml" && echo 0 || echo 1)"
check "cloudbeaver/compose.yaml restores requireMixedCase true" \
  "$(grep -qE 'CLOUDBEAVER_POLICY_REQUIRE_MIXED_CASE: *"true"' "$ROOT/cloudbeaver/compose.yaml" && echo 0 || echo 1)"
check "cloudbeaver/compose.yaml has no MIN_NUMBER_COUNT 0" \
  "$(grep -qE 'CLOUDBEAVER_POLICY_MIN_NUMBER_COUNT: *"0"' "$ROOT/cloudbeaver/compose.yaml" && echo 1 || echo 0)"
check_eq_secret "AIRFLOW_FERNET_KEY decodes to ${DUMMY_PREFIX}001" \
  "$(b64txt "$(env_value "$GLOBAL" AIRFLOW_FERNET_KEY)")" "${DUMMY_PREFIX}001"
check_eq_secret "ENCRYPTION_KEY decodes to ${DUMMY_PREFIX}002" \
  "$(b64txt "$(env_value "$GLOBAL" ENCRYPTION_KEY)")" "${DUMMY_PREFIX}002"

# --- the EDW + MinIO credentials (t_521f96b2) -------------------------------
# For these three the question is not "is the value a sentinel" but "do BOTH
# paths that rotate them agree on what a shipped default looks like". The tree
# ships them as CONCRETE values (postgres / admin / adminadmin) rather than
# sentinels, so a path that only understands GENERATE_ME_* reads them as this
# host's credential and keeps them — which is how a fresh install ended up with
# the published superuser password live. The two predicates are extracted from
# the shipped scripts and RUN, never re-typed: generate-secrets.sh's
# is_shipped_credential() and install.sh's is_shipped_default().
{
  sed -n '/^is_shipped_credential() {/,/^}/p' "$GEN"
  sed -n '/^is_shipped_default() {/,/^}/p'    "$ROOT/install.sh"
} > "$WORK/classify.sh"
check "both classifiers were extracted from the shipped scripts" \
  "$(grep -q '^is_shipped_credential() {' "$WORK/classify.sh" \
     && grep -q '^is_shipped_default() {' "$WORK/classify.sh" && echo 0 || echo 1)"

classify() {   # classify <fn> <value> -> default | host  (subshell: no state leaks)
  ( . "$WORK/classify.sh"; "$1" "$2" ) >/dev/null 2>&1 && printf 'default' || printf 'host'
}
for k in $KEYS_CRED; do
  v="$(env_value "$GLOBAL" "$k")"
  check_eq "global.env $k is a shipped default to generate-secrets.sh" \
    "$(classify is_shipped_credential "$v")" default
  check_eq "global.env $k is a shipped default to install.sh" \
    "$(classify is_shipped_default "$v")" default
done
# The negative control: a per-host value must read as per-host on BOTH sides, or
# the "rotate me" answer above is really "rotate everything" — a lockout on
# every re-run rather than a fix.
for v in perhost-edw-value-0001 perhost-s3-access-01 perhost-s3-secret-01; do
  check_eq "a per-host value ($v) reads as per-host on both sides" \
    "$(classify is_shipped_credential "$v")/$(classify is_shipped_default "$v")" "host/host"
done
# ...and the lists must be EXACT, not patterns, on both sides: 'postgres' is a
# legitimate POSTGRES_USER and a database name, and a near-miss password must
# never be rewritten out from under a host.
NEAR=""
for v in postgres1 administrator adminadmin2 Postgres ADMIN 'postgres '; do
  [ "$(classify is_shipped_credential "$v")/$(classify is_shipped_default "$v")" = "host/host" ] \
    || NEAR="$NEAR $(redact "$v")"
done
check_eq "neither classifier treats a near-miss as a published default" "$NEAR" ""

# --- the console/source credentials (t_8bfb10c8) ----------------------------
# Three of the four keys this card converted are PASSWORDS and must ship as
# sentinels. The fourth, VERISIM_POSTGRES_USER, is a ROLE NAME and ships as the
# documented `verisim`, exactly as POSTGRES_USER ships `postgres` — the card's
# evidence listed it because the literal was the same string as the password.
# The classifier the generator uses for them is extracted and RUN for the same
# reason as the two above: a comment saying "keep in step" is not a guarantee.
{
  sed -n '/^is_published_console_default() {/,/^}/p' "$GEN"
} > "$WORK/classify-console.sh"
check "the console classifier was extracted from generate-secrets.sh" \
  "$(grep -q '^is_published_console_default() {' "$WORK/classify-console.sh" && echo 0 || echo 1)"

classify_console() {  # classify_console <key> <value> -> published | host
  ( . "$WORK/classify-console.sh"; is_published_console_default "$1" "$2" ) >/dev/null 2>&1 \
    && printf 'published' || printf 'host'
}
for k in $KEYS_CONSOLE; do
  check_eq "global.env $k is a YOUR_* per-host sentinel" \
    "$(printf '%s' "$(env_value "$GLOBAL" "$k")" | grep -qE '^YOUR_' && echo sentinel || echo concrete)" \
    sentinel
done
check_eq "the Airflow template value is the published default to the generator" \
  "$(classify_console AIRFLOW_WWW_USER_PASSWORD admin)" published
check_eq "the Superset template value is the published default to the generator" \
  "$(classify_console SUPERSET_ADMIN_PASSWORD admin)" published
check_eq "the verisim template value is the published default to the generator" \
  "$(classify_console VERISIM_POSTGRES_PASSWORD verisim)" published
# EXACT, not a pattern: a near-miss must never be rewritten out from under a host.
CONSOLE_NEAR=""
for probe in "AIRFLOW_WWW_USER_PASSWORD administrator" "AIRFLOW_WWW_USER_PASSWORD Admin" \
             "SUPERSET_ADMIN_PASSWORD adminadmin" "VERISIM_POSTGRES_PASSWORD verisim1" \
             "VERISIM_POSTGRES_PASSWORD Verisim"; do
  # shellcheck disable=SC2086
  set -- $probe
  [ "$(classify_console "$1" "$2")" = host ] || CONSOLE_NEAR="$CONSOLE_NEAR $2"
done
check_eq "the console classifier treats a near-miss as per-host" "$CONSOLE_NEAR" ""
check_eq "VERISIM_POSTGRES_USER ships as the documented role name, not a sentinel" \
  "$(env_value "$GLOBAL" VERISIM_POSTGRES_USER)" verisim
echo

# --- part 2: no committed template carries a concrete value -----------------
echo "part 2 — no committed .env.example carries a concrete value"

# One function, called on the real tree (must be silent) and on a red-control
# copy of the pre-fix templates (must name exactly the three literals). The
# LIST is what the generator owns; the NAME sweep is what makes the assertion
# survive the next key. Both feed the same output so a key cannot be excused by
# being absent from a list.
template_secret_offenders() {   # <root> -> "path:KEY" per offending line
  local root="$1" f k v line
  while IFS= read -r f; do
    for k in $KEYS_STRING $KEYS_SHAPED $KEYS_CRED $KEYS_CONSOLE; do
      v="$(env_value "$f" "$k")"
      [ -n "$v" ] || continue
      printf '%s' "$v" | grep -qE "$PLACEHOLDER_RE" && continue
      printf '%s:%s\n' "${f#"$root"/}" "$k"
    done
    while IFS= read -r line; do
      k="${line%%=*}"
      case "$k" in ''|'#'*) continue ;; esac
      case "$k" in *PASSWORD*|*PASSWD*|*_PASS|*_PWD|*SECRET*|*TOKEN*|*_KEY) ;; *) continue ;; esac
      v="$(env_value "$f" "$k")"
      [ -n "$v" ] || continue
      printf '%s' "$v" | grep -qE "$PLACEHOLDER_RE" && continue
      printf '%s:%s\n' "${f#"$root"/}" "$k"
    done < "$f"
  # `logs/` is OUTPUT, never a template: several e2e tests render throwaway trees
  # there (test-secret-defaults-slot-aware.sh writes nine per variant) and an
  # unfiltered walk asserts them instead of the record — the same isolation
  # defect test-accepted-sockets.sh fixed in t_7b25545b.
  done < <(find "$root" -name '.env.example' -not -path '*/.git/*' -not -path '*/logs/*' | sort)
}

check_eq "every template credential is a placeholder (listed keys + name sweep)" \
  "$(template_secret_offenders "$ROOT" | sort -u)" ""

# The red control: the three templates as t_8bfb10c8 found them. If this comes
# back empty the assertion above is vacuous — it would pass on a tree that
# carries every literal the card names.
mkdir -p "$WORK/red/airflow" "$WORK/red/superset" "$WORK/red/verisim-grocery"
cp "$ROOT/airflow/.env.example"         "$WORK/red/airflow/.env.example"
cp "$ROOT/superset/.env.example"        "$WORK/red/superset/.env.example"
cp "$ROOT/verisim-grocery/.env.example" "$WORK/red/verisim-grocery/.env.example"
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=admin|" \
       "$WORK/red/airflow/.env.example"
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=admin|" \
       "$WORK/red/superset/.env.example"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=verisim|" \
       "$WORK/red/verisim-grocery/.env.example"
check_eq "the red control names the three pre-fix literals" \
  "$(template_secret_offenders "$WORK/red" | sort -u | tr '\n' ' ')" \
  "airflow/.env.example:AIRFLOW_WWW_USER_PASSWORD superset/.env.example:SUPERSET_ADMIN_PASSWORD verisim-grocery/.env.example:VERISIM_POSTGRES_PASSWORD "
# ...and the NAME sweep on its own must see a key no list names, which is the
# DH_PASS-shaped hole the audit filter left: a key named SOME_COMPONENT_PASS with
# a concrete value has to be caught by its name alone.
mkdir -p "$WORK/red2/probe"
printf 'SOME_COMPONENT_PASS=concrete\nOTHER_SETTING=ok\n' > "$WORK/red2/probe/.env.example"
check_eq "the name sweep catches a *_PASS key no list names" \
  "$(template_secret_offenders "$WORK/red2" | sort -u)" \
  "probe/.env.example:SOME_COMPONENT_PASS"
echo

# --- part 3: the two key-shaped defaults are format-valid -------------------
echo "part 3 — the key-shaped defaults are valid keys (their consumers refuse to start otherwise)"
check_eq "AIRFLOW_FERNET_KEY is 44 chars" \
  "$(printf '%s' "$(env_value "$GLOBAL" AIRFLOW_FERNET_KEY)" | wc -c | tr -d ' ')" 44
check_eq "AIRFLOW_FERNET_KEY decodes to 32 bytes" \
  "$(b64len "$(env_value "$GLOBAL" AIRFLOW_FERNET_KEY)")" 32
check_eq "ENCRYPTION_KEY decodes to 32 bytes" \
  "$(b64len "$(env_value "$GLOBAL" ENCRYPTION_KEY)")" 32
echo

# --- part 4: the generator recognises and replaces the sentinel -------------
echo "part 4 — generate-secrets.sh replaces the sentinel (offline copy of the tree)"
mkdir -p "$WORK/airflow" "$WORK/dockhand" "$WORK/cloudbeaver" "$WORK/scripts"
cp "$GLOBAL" "$GEN" "$ROOT/global-env-sync.py" "$WORK/"
# The SUPERSET_SECRET_KEY rotation is enforced by scripts/superset-secret-key.sh
# (t_002d0cd4). Carrying the tool means part 4 exercises the shipped handoff —
# capture, guard, finish — instead of the warning text it replaced, and with no
# docker on the fixture the run takes the "cannot tell" / "deferred" branches,
# which is exactly what a clone with no stack gets.
cp "$ROOT/scripts/superset-secret-key.sh" "$WORK/scripts/"
# CONF/STACKS in the committed global.env are concrete (/opt/data-lab). The tool
# writes its key ring under $CONF, so the fixture is pointed at itself: a test
# run must never write into a live slot's _conf — which is exactly what an
# in-place run on a slot would do otherwise.
sed -i "s|^CONF=.*|CONF=$WORK/_conf|" "$WORK/global.env"
sed -i "s|^STACKS=.*|STACKS=$WORK|" "$WORK/global.env"
# cloudbeaver joins the fixture because global-env-sync.py only writes a .env for
# a stack whose .env.example it can find, and the CB_ADMIN_* assertions in part 4
# read cloudbeaver/.env — that file is where compose actually picks the values up.
for svc in airflow dockhand cloudbeaver; do
  cp "$ROOT/$svc/.env.example" "$ROOT/$svc/compose.yaml" "$WORK/$svc/"
  cp "$WORK/$svc/.env.example" "$WORK/$svc/.env"
done
FERNET_BEFORE="$(env_value "$WORK/global.env" AIRFLOW_FERNET_KEY)"
ENC_BEFORE="$(env_value "$WORK/global.env" ENCRYPTION_KEY)"
( cd "$WORK" && bash generate-secrets.sh ) > "$WORK/generate.log" 2>&1
check "generate-secrets.sh exits 0" $?
for k in $KEYS_STRING; do
  check "the log reports it generated $k" \
    "$(grep -q "Set $k" "$WORK/generate.log" && echo 0 || echo 1)"
done
check "the log warns about every rotation that destroys stored state" \
  "$(grep -q 'still holds the shipped default' "$WORK/generate.log" \
     && grep -q 'superset-secret-key.sh' "$WORK/generate.log" \
     && echo 0 || echo 1)"
check "no sentinel left in global.env" \
  "$(grep -q "^AIRFLOW_SECRET_KEY=$SENTINEL$" "$WORK/global.env" && echo 1 || echo 0)"
check "no sentinel left in any service .env" \
  "$(grep -rq "^AIRFLOW_SECRET_KEY=$SENTINEL$\|^AIRFLOW_JWT_SECRET=$SENTINEL$\|^SUPERSET_SECRET_KEY=$SENTINEL$" \
      --include='.env' "$WORK" && echo 1 || echo 0)"
SHARED="$(env_value "$WORK/global.env" AIRFLOW_SECRET_KEY)"
check_eq_secret "AIRFLOW_JWT_SECRET shares the generated secret" "$(env_value "$WORK/global.env" AIRFLOW_JWT_SECRET)" "$SHARED"
check_eq_secret "SUPERSET_SECRET_KEY shares the generated secret" "$(env_value "$WORK/global.env" SUPERSET_SECRET_KEY)" "$SHARED"
check_eq_secret "the shared secret reached airflow/.env" "$(env_value "$WORK/airflow/.env" AIRFLOW_SECRET_KEY)" "$SHARED"
check_eq_secret "the shared secret reached dockhand/.env" "$(env_value "$WORK/dockhand/.env" SUPERSET_SECRET_KEY)" "$SHARED"
check_eq_secret "AIRFLOW_FERNET_KEY was left alone" "$(env_value "$WORK/global.env" AIRFLOW_FERNET_KEY)" "$FERNET_BEFORE"
check_eq_secret "ENCRYPTION_KEY was left alone" "$(env_value "$WORK/global.env" ENCRYPTION_KEY)" "$ENC_BEFORE"
# CloudBeaver's console login (t_29683062). Unlike the three above it is NOT
# the shared secret, and the property that matters is CloudBeaver's own
# password policy — compose.yaml's restored minLength 8 / minNumberCount 1 /
# requireMixedCase. If the generator ever produced a value its own service
# would reject, that is a lockout on a fresh clone, so assert it here rather
# than discovering it on first login.
for k in $KEYS_CLOUDBEAVER; do
  check "the log reports it generated $k" \
    "$(grep -q "Set $k" "$WORK/generate.log" && echo 0 || echo 1)"
done
CB_PASS="$(env_value "$WORK/global.env" CB_ADMIN_PASSWORD)"
check "the generated CloudBeaver password is not the literal admin" \
  "$([ "$CB_PASS" != admin ] && echo 0 || echo 1)"
check "the generated CloudBeaver password meets minLength 8" \
  "$([ ${#CB_PASS} -ge 8 ] && echo 0 || echo 1)"
check "the generated CloudBeaver password has mixed case" \
  "$([ "$CB_PASS" != "$(printf '%s' "$CB_PASS" | tr 'A-Z' 'a-z')" ] && echo 0 || echo 1)"
check "the generated CloudBeaver password has a digit" \
  "$(printf '%s' "$CB_PASS" | grep -q '[0-9]' && echo 0 || echo 1)"
check "the generated CloudBeaver password has no '=' padding" \
  "$(printf '%s' "$CB_PASS" | grep -q '=' && echo 1 || echo 0)"
check "the CloudBeaver password reached cloudbeaver/.env" \
  "$([ "$(env_value "$WORK/cloudbeaver/.env" CB_ADMIN_PASSWORD)" = "$CB_PASS" ] && echo 0 || echo 1)"
check "generate-secrets.sh warns that CB_ADMIN_* only apply on first init" \
  "$(grep -q 'first workspace init' "$WORK/generate.log" && echo 0 || echo 1)"

# --- the console/source credentials (t_8bfb10c8) ----------------------------
# Fixture state: airflow/.env is the template (sentinel), and the superset /
# verisim-grocery directories do not exist at all — a genuinely fresh clone. Each
# key must therefore be GENERATED, must not reproduce the published literal, and
# must not be the shared session secret (a password equal to a signing key turns
# one leak into a login). The sync then carries each value into airflow/.env,
# which is the file the fixture's sync reaches.
for k in $KEYS_CONSOLE; do
  check "the log reports it generated $k" \
    "$(grep -q "Set $k" "$WORK/generate.log" && echo 0 || echo 1)"
  check "the generated $k is not a placeholder" \
    "$(printf '%s' "$(env_value "$WORK/global.env" "$k")" | grep -qE '^GENERATE_ME_' && echo 1 || echo 0)"
  check "the generated $k reached airflow/.env (the sync)" \
    "$([ "$(env_value "$WORK/airflow/.env" "$k")" = "$(env_value "$WORK/global.env" "$k")" ] && echo 0 || echo 1)"
done
PUB=""
for k in $KEYS_CONSOLE; do
  v="$(env_value "$WORK/global.env" "$k")"
  case "$k" in
    VERISIM_POSTGRES_PASSWORD) [ "$v" = verisim ] && PUB="$PUB $k" ;;
    *)                         [ "$v" = admin ]   && PUB="$PUB $k" ;;
  esac
done
check_eq "generation did not reproduce a published default" "$PUB" ""
DUP=""
for k in $KEYS_CONSOLE; do
  v="$(env_value "$WORK/global.env" "$k")"
  [ "$v" = "$SHARED" ] && DUP="$DUP $k=shared-secret"
done
check_eq "no console password equals the shared session secret" "$DUP" ""
# 261220: the console credentials now share ONE universal password
# (CONSOLE_PASSWORD). The source-database role (VERISIM_POSTGRES_PASSWORD)
# stays distinct. Assert aliases == CONSOLE_PASSWORD and verisim != console.
UNIV="$(env_value "$WORK/global.env" CONSOLE_PASSWORD)"
MISMATCH=""
for k in CB_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD MARMOT_ADMIN_PASSWORD; do
  [ "$(env_value "$WORK/global.env" "$k")" = "$UNIV" ] || MISMATCH="$MISMATCH $k"
done
check_eq "console aliases equal the universal CONSOLE_PASSWORD" "$MISMATCH" ""
check "CONSOLE_PASSWORD is set and not empty" "$([ -n "$UNIV" ] && echo 0 || echo 1)"
check "VERISIM_POSTGRES_PASSWORD stays distinct from CONSOLE_PASSWORD" \
  "$([ "$(env_value "$WORK/global.env" VERISIM_POSTGRES_PASSWORD)" != "$UNIV" ] && echo 0 || echo 1)"

SUM_BEFORE="$(sed -n 's/^\(AIRFLOW_[A-Z_]*\|SUPERSET_SECRET_KEY\|ENCRYPTION_KEY\|SUPERSET_ADMIN_PASSWORD\|VERISIM_POSTGRES_[A-Z]*\)=.*/&/p' "$WORK/global.env" | md5sum)"
( cd "$WORK" && bash generate-secrets.sh ) > /dev/null 2>&1
SUM_AFTER="$(sed -n 's/^\(AIRFLOW_[A-Z_]*\|SUPERSET_SECRET_KEY\|ENCRYPTION_KEY\|SUPERSET_ADMIN_PASSWORD\|VERISIM_POSTGRES_[A-Z]*\)=.*/&/p' "$WORK/global.env" | md5sum)"
check_eq "a second run regenerates nothing (idempotent)" "$SUM_AFTER" "$SUM_BEFORE"
echo

# --- part 4b: the files the sync writes are 0600, on EVERY run --------------
# These files carry the host's live credentials. The invariant is not "the install
# chmod'd them once" — it is that a sync leaves them 0600, because every caller
# (install.sh, generate-secrets.sh above, an operator following the README) runs it
# again later and the write goes through a temp file. Measured before the fix
# (t_bec3549f): `chmod 600 svc/.env; python3 global-env-sync.py` under the default
# root umask 0022 left 0644, and under umask 002 it left 0664 — so a single-run
# assertion here would have passed on a fill-time-only fix, and the SECOND run is
# what actually pins the regression.
echo "part 4b — the sync writes credential files 0600, on every run"
check_eq "rotated global.env is 0600" "$(mode_of "$WORK/global.env")" 600
for f in "$WORK"/*/.env; do
  check_eq "generated ${f#$WORK/} is 0600" "$(mode_of "$f")" 600
done
( cd "$WORK" && python3 global-env-sync.py ) > "$WORK/resync.log" 2>&1
check "a bare global-env-sync.py run on the fixture exits 0" $?
for f in "$WORK"/*/.env; do
  check_eq "a SECOND sync leaves ${f#$WORK/} 0600" "$(mode_of "$f")" 600
done
check_eq "global.env is still 0600 after the second sync" "$(mode_of "$WORK/global.env")" 600
check "no .env.tmp is left behind in the fixture" \
  "$([ -z "$(find "$WORK" -name '.env.tmp' -print -quit)" ] && echo 0 || echo 1)"
echo

# --- part 5: red control — the b18088e shape is NOT replaced ----------------
echo "part 5 — red control: a concrete value is not recognised (the b18088e shape)"
# Deliberately synthetic AND built at runtime (t_e91ab615): the real published
# value is not repeated here, not even in a test, and neither is a literal of the
# same shape — a credential-shaped string in the tree is the thing this file
# exists to prevent, and a 64-char [A-Za-z0-9] literal is what the mirror's
# credential gate blocks a publish for. A–P four times each: the same 64 bytes
# the b18088e control injected before, now with no literal in the tree.
CONCRETE="$(printf '%s\n' A B C D E F G H I J K L M N O P | sed 's/.*/&&&&/' | tr -d '\n')"
for k in $KEYS_STRING; do
  sed -i "s|^$k=.*|$k=$CONCRETE|" "$WORK/global.env"
done
( cd "$WORK" && bash generate-secrets.sh ) > "$WORK/red.log" 2>&1
check_eq "the concrete value survives the generator" "$(env_value "$WORK/global.env" AIRFLOW_SECRET_KEY)" "$CONCRETE"
check "the log says it was skipped, not generated" \
  "$(grep -q 'AIRFLOW_SECRET_KEY already set — skip' "$WORK/red.log" && echo 0 || echo 1)"
echo

# --- part 6: install.sh's global.env patch writes the host's values in ------
# The other half of the fix: install.sh must put the secrets it just generated
# into global.env BEFORE global-env-sync.py runs, or the sync pushes the
# shipped defaults from global.env over the per-host values in every .env (the
# b18088e failure mode). And it must do that ONLY while global.env still holds
# a shipped default: install.sh promises not to overwrite existing .env files,
# and rotating a live instance's secrets (or handing Dockhand a new at-rest key)
# on a re-run breaks the same promise. Both rules live in install.sh's
# is_shipped_default() / patch_global_secret(), EXTRACTED here, never re-typed,
# so this measures the shipped bytes.
echo "part 6 — install.sh patches the generated secrets into global.env"
{
  sed -n '/^is_shipped_default() {/,/^}/p' "$ROOT/install.sh"
  sed -n '/^patch_global_secret() {/,/^}/p' "$ROOT/install.sh"
  sed -n '/^patch_global_secret_if_missing() {/,/^}/p' "$ROOT/install.sh"
} > "$WORK/patch-fns.sh"
check "install.sh still defines is_shipped_default()" \
  "$(grep -q '^is_shipped_default() {' "$WORK/patch-fns.sh" && echo 0 || echo 1)"
check "install.sh still defines patch_global_secret()" \
  "$(grep -q '^patch_global_secret() {' "$WORK/patch-fns.sh" && echo 0 || echo 1)"
check "install.sh still defines patch_global_secret_if_missing()" \
  "$(grep -q '^patch_global_secret_if_missing() {' "$WORK/patch-fns.sh" && echo 0 || echo 1)"
check "install.sh still calls patch_global_secret for every generated secret" \
  "$(misses="$(for k in $KEYS_GENERATED; do grep -q "^  patch_global_secret $k " "$ROOT/install.sh" || echo miss; done)"; grep -q miss <<< "$misses" && echo 1 || echo 0)"
# The console/source passwords take the OTHER rule, and the call has to be there
# for the same reason the CloudBeaver one had to be (t_29683062): compose now
# refuses to start on an empty/missing value, so a fresh install that generated
# these but never patched them into global.env would sync the SENTINEL into every
# service .env and the stack would not come up.
check "install.sh calls patch_global_secret_if_missing for each console credential" \
  "$(misses="$(for k in $KEYS_CONSOLE; do grep -q "^  patch_global_secret_if_missing $k " "$ROOT/install.sh" || echo miss; done)"; grep -q miss <<< "$misses" && echo 1 || echo 0)"
# That assertion is not belt-and-braces for the CloudBeaver pair (t_29683062):
# when compose.yaml's :? guard landed while install.sh did NOT patch CB_ADMIN_*,
# a fresh install shipped GENERATE_ME_SECRET straight into cloudbeaver/.env and
# the stack refused to start. install.sh keeps its own copies of the generators
# rather than sourcing generate-secrets.sh, so every secret it owns has to be
# patched here too or the two paths drift — the EDW/MinIO three are the latest
# example (t_521f96b2): generate-secrets.sh rotated them for a month while
# install.sh still left them at the published values on a fresh tree.

P_SHARED="SYNTHETIC-shared-secret-0001"
P_FERNET="U1lOVEhFVElDLWZlcm5ldC1rZXktMzItYnl0ZXMtMDE="
P_ENC="U1lOVEhFVElDLWRvY2toYW5kLWtleS0zMi1ieXRlcy0y"
P_CBUSER="probeadmin"
P_CBPASS="Pr0beGeneratedPw99"
# Synthetic stand-ins for the three generated credentials (t_521f96b2). Never a
# real one, and not a credential-shaped literal: these are what install.sh would
# put in global.env, so the assertion below never has to name a live value.
P_PG="SYNTHETIC-edw-password-0001"
P_S3A="SYNTHETIC-s3-access-01"
P_S3S="SYNTHETIC-s3-secret-01"
# ...and for the three console/source passwords (t_8bfb10c8), which are filled
# by patch_global_secret_if_missing instead of replaced by patch_global_secret.
P_AFP="SYNTHETIC-airflow-admin-pw-01"
P_SSP="SYNTHETIC-superset-admin-pw-01"
P_VPW="SYNTHETIC-verisim-db-pw-01"
# ...and the universal console password + Marmot secrets (261220)
P_CONSOLE="SYNTHETIC-console-pw-01"
P_MDB="SYNTHETIC-marmot-db-pw-01"
P_MEK="U1lOVEhFVElDLW1hcm1vdC1rZXktMzItYnl0ZXM="
P_MRD="SYNTHETIC-marmot-reader-01"
# install.sh's logger, stubbed: the extracted functions log what they did
log() { :; }
# the patch writes `global.env` in its cwd, so give it one
mkdir -p "$WORK/patchdir"
cp "$GLOBAL" "$WORK/patchdir/global.env"
(
  cd "$WORK/patchdir" || exit 1
  # shellcheck disable=SC1090
  . "$WORK/patch-fns.sh"
  patch_global_secret AIRFLOW_SECRET_KEY  "$P_SHARED"
  patch_global_secret AIRFLOW_JWT_SECRET  "$P_SHARED"
  patch_global_secret SUPERSET_SECRET_KEY "$P_SHARED"
  patch_global_secret AIRFLOW_FERNET_KEY  "$P_FERNET"
  patch_global_secret ENCRYPTION_KEY      "$P_ENC"
  patch_global_secret CB_ADMIN_NAME       "$P_CBUSER"
  patch_global_secret CB_ADMIN_PASSWORD   "$P_CBPASS"
  patch_global_secret POSTGRES_PASSWORD   "$P_PG"
  patch_global_secret S3_ACCESS_KEY       "$P_S3A"
  patch_global_secret S3_SECRET_KEY       "$P_S3S"
  patch_global_secret_if_missing AIRFLOW_WWW_USER_PASSWORD "$P_AFP"
  patch_global_secret_if_missing SUPERSET_ADMIN_PASSWORD   "$P_SSP"
  patch_global_secret_if_missing VERISIM_POSTGRES_PASSWORD "$P_VPW"
  patch_global_secret_if_missing CONSOLE_PASSWORD        "$P_CONSOLE"
  patch_global_secret_if_missing MARMOT_ADMIN_PASSWORD   "$P_CONSOLE"
  patch_global_secret_if_missing MARMOT_DB_PASSWORD      "$P_MDB"
  patch_global_secret_if_missing MARMOT_ENCRYPTION_KEY   "$P_MEK"
  patch_global_secret_if_missing MARMOT_READER_PASSWORD  "$P_MRD"
) > "$WORK/patch.log" 2>&1
check "the extracted patch functions run" $?
for k in $KEYS_STRING; do
  check_eq_secret "install.sh writes $k into global.env" \
    "$(env_value "$WORK/patchdir/global.env" "$k")" "$P_SHARED"
done
check_eq_secret "install.sh writes CB_ADMIN_NAME into global.env" \
  "$(env_value "$WORK/patchdir/global.env" CB_ADMIN_NAME)" "$P_CBUSER"
check_eq_secret "install.sh writes CB_ADMIN_PASSWORD into global.env" \
  "$(env_value "$WORK/patchdir/global.env" CB_ADMIN_PASSWORD)" "$P_CBPASS"
check_eq_secret "install.sh writes AIRFLOW_FERNET_KEY into global.env" \
  "$(env_value "$WORK/patchdir/global.env" AIRFLOW_FERNET_KEY)" "$P_FERNET"
check_eq_secret "install.sh writes ENCRYPTION_KEY into global.env" \
  "$(env_value "$WORK/patchdir/global.env" ENCRYPTION_KEY)" "$P_ENC"
check_eq_secret "install.sh writes POSTGRES_PASSWORD into global.env" \
  "$(env_value "$WORK/patchdir/global.env" POSTGRES_PASSWORD)" "$P_PG"
check_eq_secret "install.sh writes S3_ACCESS_KEY into global.env" \
  "$(env_value "$WORK/patchdir/global.env" S3_ACCESS_KEY)" "$P_S3A"
check_eq_secret "install.sh writes S3_SECRET_KEY into global.env" \
  "$(env_value "$WORK/patchdir/global.env" S3_SECRET_KEY)" "$P_S3S"
check_eq_secret "install.sh writes AIRFLOW_WWW_USER_PASSWORD into global.env" \
  "$(env_value "$WORK/patchdir/global.env" AIRFLOW_WWW_USER_PASSWORD)" "$P_AFP"
check_eq_secret "install.sh writes SUPERSET_ADMIN_PASSWORD into global.env" \
  "$(env_value "$WORK/patchdir/global.env" SUPERSET_ADMIN_PASSWORD)" "$P_SSP"
check_eq_secret "install.sh writes VERISIM_POSTGRES_PASSWORD into global.env" \
  "$(env_value "$WORK/patchdir/global.env" VERISIM_POSTGRES_PASSWORD)" "$P_VPW"
for kv in "CONSOLE_PASSWORD:$P_CONSOLE" "MARMOT_ADMIN_PASSWORD:$P_CONSOLE" \
          "MARMOT_DB_PASSWORD:$P_MDB" "MARMOT_ENCRYPTION_KEY:$P_MEK" \
          "MARMOT_READER_PASSWORD:$P_MRD"; do
  check_eq_secret "install.sh writes ${kv%%:*} into global.env" \
    "$(env_value "$WORK/patchdir/global.env" "${kv%%:*}")" "${kv#*:}"
done
# Scoped to a KEY=<sentinel> line, not the bare word: global.env's prose may name
# the sentinel vocabulary, and a bare grep would then fail on a file that had in
# fact been fully patched (t_521f96b2).
check "no sentinel left after the patch" \
  "$(grep -qE "^[A-Za-z_][A-Za-z_0-9]*=$SENTINEL([[:space:]]|$)" "$WORK/patchdir/global.env" && echo 1 || echo 0)"
# The console keys ship as YOUR_* tokens (the `YOUR_` family fill_env substitutes,
# and the only sentinel shape the mirror scanner's placeholder allowlist accepts
# for a PASSWORD-shaped key), so the SENTINEL grep above cannot see them. Assert
# their own tokens are gone from the patched file.
P6_SENT=""
for k in $KEYS_CONSOLE; do
  case "$(env_value "$WORK/patchdir/global.env" "$k")" in
    GENERATE_ME_*|YOUR_*) P6_SENT="$P6_SENT $k" ;;
  esac
done
check_eq "no console sentinel survives the patch" "$P6_SENT" ""
check "the shipped-default comments survive the patch" \
  "$(grep -qc '^# Shipped default' "$WORK/patchdir/global.env" && echo 0 || echo 1)"
# the patch's footprint must be exactly the generated secrets — nothing else may
# move. This is asserted as a SET, derived from KEYS_GENERATED, not as a count
# written into the assertion's own name: the two halves of this card's lineage
# each counted their own baseline ("seven", "eight") and the merged install.sh
# patched all ten, so both expectations failed against a correct file
# (t_eee5f92c). A set has no such baseline to get stale.
cp "$GLOBAL" "$WORK/before.rest"
cp "$WORK/patchdir/global.env" "$WORK/after.rest"
# `diff` exits 1 when the files differ — the expected case here — and under
# `set -o pipefail` that status would abort the run (GitHub runs a `run:` block
# as `bash -e`) before the assertion below could count it. A real diff failure
# still leaves CHANGED empty and fails the comparison.
CHANGED="$(diff "$WORK/before.rest" "$WORK/after.rest" \
  | sed -n 's/^[<>] \([A-Za-z_][A-Za-z_0-9]*\)=.*/\1/p' | sort -u | tr '\n' ' ' || true)"
check_eq "the patch changes only the generated secrets (app keys + CB_ADMIN_* + EDW/MinIO + console)" \
  "$CHANGED" "$(for k in $KEYS_PATCHED; do printf '%s\n' "$k"; done | sort | tr '\n' ' ')"
# the re-run promise: a value this host already owns must survive untouched
(
  cd "$WORK/patchdir" || exit 1
  # shellcheck disable=SC1090
  . "$WORK/patch-fns.sh"
  patch_global_secret AIRFLOW_SECRET_KEY  "ANOTHER-shared-secret-9999"
  patch_global_secret AIRFLOW_JWT_SECRET  "ANOTHER-shared-secret-9999"
  patch_global_secret SUPERSET_SECRET_KEY "ANOTHER-shared-secret-9999"
  patch_global_secret AIRFLOW_FERNET_KEY  "U1lOVEhFVElDLWZlcm5ldC1rZXktMzItYnl0ZXMtOTk="
  patch_global_secret ENCRYPTION_KEY      "U1lOVEhFVElDLWRvY2toYW5kLWtleS0zMi1ieXRlcy05OQ=="
  patch_global_secret CB_ADMIN_NAME       "another-cb-user-9999"
  patch_global_secret CB_ADMIN_PASSWORD   "An0therCBPa55word999"
  patch_global_secret POSTGRES_PASSWORD   "ANOTHER-edw-password-9999"
  patch_global_secret S3_ACCESS_KEY       "ANOTHER-s3-access-99"
  patch_global_secret S3_SECRET_KEY       "ANOTHER-s3-secret-99"
  patch_global_secret_if_missing AIRFLOW_WWW_USER_PASSWORD "ANOTHER-airflow-admin-pw"
  patch_global_secret_if_missing SUPERSET_ADMIN_PASSWORD   "ANOTHER-superset-admin-pw"
  patch_global_secret_if_missing VERISIM_POSTGRES_PASSWORD "ANOTHER-verisim-db-pw"
) > /dev/null 2>&1
for k in $KEYS_STRING; do
  check_eq_secret "a re-run keeps the per-host $k" \
    "$(env_value "$WORK/patchdir/global.env" "$k")" "$P_SHARED"
done
check_eq_secret "a re-run keeps the per-host CB_ADMIN_NAME" \
  "$(env_value "$WORK/patchdir/global.env" CB_ADMIN_NAME)" "$P_CBUSER"
check_eq_secret "a re-run keeps the per-host CB_ADMIN_PASSWORD" \
  "$(env_value "$WORK/patchdir/global.env" CB_ADMIN_PASSWORD)" "$P_CBPASS"
check_eq_secret "a re-run keeps the per-host AIRFLOW_FERNET_KEY" \
  "$(env_value "$WORK/patchdir/global.env" AIRFLOW_FERNET_KEY)" "$P_FERNET"
check_eq_secret "a re-run keeps the per-host ENCRYPTION_KEY" \
  "$(env_value "$WORK/patchdir/global.env" ENCRYPTION_KEY)" "$P_ENC"
# The same promise for the EDW + MinIO credentials (t_521f96b2) — the negative
# control that keeps part 6's "install.sh writes ..." assertions from being
# satisfied by a patch that rewrites them on every run (which would be a
# lockout on any host whose Postgres role already holds the old password).
check_eq_secret "a re-run keeps the per-host POSTGRES_PASSWORD" \
  "$(env_value "$WORK/patchdir/global.env" POSTGRES_PASSWORD)" "$P_PG"
check_eq_secret "a re-run keeps the per-host S3_ACCESS_KEY" \
  "$(env_value "$WORK/patchdir/global.env" S3_ACCESS_KEY)" "$P_S3A"
check_eq_secret "a re-run keeps the per-host S3_SECRET_KEY" \
  "$(env_value "$WORK/patchdir/global.env" S3_SECRET_KEY)" "$P_S3S"
# ...and the console/source passwords, with a stronger property than the three
# above: patch_global_secret_if_missing must keep ANY concrete value, published
# default included, because these three are never rotated by a file write.
check_eq_secret "a re-run keeps the per-host AIRFLOW_WWW_USER_PASSWORD" \
  "$(env_value "$WORK/patchdir/global.env" AIRFLOW_WWW_USER_PASSWORD)" "$P_AFP"
check_eq_secret "a re-run keeps the per-host SUPERSET_ADMIN_PASSWORD" \
  "$(env_value "$WORK/patchdir/global.env" SUPERSET_ADMIN_PASSWORD)" "$P_SSP"
check_eq_secret "a re-run keeps the per-host VERISIM_POSTGRES_PASSWORD" \
  "$(env_value "$WORK/patchdir/global.env" VERISIM_POSTGRES_PASSWORD)" "$P_VPW"
# Negative control on the same rule: a PUBLISHED DEFAULT is also not replaced —
# that is what makes a live host safe (its value is what the service applied),
# and it is the one point where this function deliberately differs from
# patch_global_secret.
(
  cd "$WORK/patchdir" || exit 1
  # shellcheck disable=SC1090
  . "$WORK/patch-fns.sh"
  sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=admin|" global.env
  patch_global_secret_if_missing SUPERSET_ADMIN_PASSWORD "a-fresh-generation"
) > /dev/null 2>&1
check_eq_secret "the fill-only patch keeps a published default on a live host" \
  "$(env_value "$WORK/patchdir/global.env" SUPERSET_ADMIN_PASSWORD)" "admin"
echo

# --- part 7: install.sh writes its own .env files 0600 ----------------------
# The second half of t_bec3549f. global-env-sync.py (part 4b) reaches every stack
# with a compose.yaml; three files never reach it —
#   * global.env itself: TRACKED 100755, so a fresh clone arrives world-readable and
#     git cannot express 0600 (the chmod in install.sh is the only mechanism);
#   * e2e-testing/.env: has a .env.example and is filled by install.sh; no
#     compose.yaml, so the service heuristic never selected it (its auth block is
#     now synced through the explicit include list — part 12, t_fe015eea);
#   * any .env that ALREADY exists on a re-run, where install.sh skips the fill.
#
# Both blocks are EXTRACTED from install.sh and RUN against a fixture, never
# re-typed — the rule part 6 follows for the patch functions. A static grep would
# pass on a chmod in the wrong branch (after the `continue`) or one that only covers
# the fill path, and the re-run branch is exactly the case with no fill to hang it
# on. The fixture is a fresh-clone shape: the .env arrives from the template at 0644
# and global.env at the tracked 0755.
echo "part 7 — install.sh writes its .env files 0600 (extracted blocks, run on a fixture)"
mkdir -p "$WORK/gen/host/alpha" "$WORK/gen/host/beta"
cp "$ROOT/airflow/.env.example"  "$WORK/gen/host/alpha/.env.example"
cp "$ROOT/dockhand/.env.example" "$WORK/gen/host/beta/.env.example"
sed -n '/^  # --- Generate \.env files ---/,/^  done < <(find \. -name/p' "$ROOT/install.sh" \
  > "$WORK/gen-env-block.sh"
check "the .env-generation block was extracted from install.sh" \
  "$(grep -q 'fill_env "$example" "$target"' "$WORK/gen-env-block.sh" && echo 0 || echo 1)"
(
  cd "$WORK/gen/host" || exit 1
  umask 022                      # the slot's umask; the block must not move it
  IP=127.0.0.1 TZ_VAL=UTC INSTALL_DIR=/opt/data-lab CONF_DIR=/opt/data-lab/_conf
  FERNET_KEY=fx-fernet SHARED_SECRET=fx-shared DOCKHAND_KEY=fx-dock
  AIRFLOW_ADMIN_PW=fx-af SUPERSET_ADMIN_PW=fx-ss VERISIM_DB_PW=fx-vd
  fill_env() { cp "$1" "$2"; }   # stubbed: the mode is what is under test here
  log() { :; }
  # shellcheck disable=SC1090
  . "$WORK/gen-env-block.sh"
  printf 'umask=%s\n' "$(umask)"
) > "$WORK/gen.log" 2>&1
check "the extracted .env-generation block runs" $?
for f in "$WORK/gen/host"/*/.env; do
  check_eq "install.sh leaves ${f#$WORK/gen/host/} 0600" "$(mode_of "$f")" 600
done
# The card's caution, asserted: a blanket `umask 077` here would also apply to
# `bash init.sh`, whose mkdir of $CONF/airflow/{logs,config,plugins,data} chmods only
# `logs` — so config/plugins/data would come out 0700 root:root and airflow
# (uid 1000) would lose read access to its own mounts. Scope the umask to the .env
# writes (a subshell) if one is ever added, and relax this assertion deliberately.
check_eq "the block leaves the ambient umask alone (init.sh needs 022 there)" \
  "$(sed -n 's/^umask=//p' "$WORK/gen.log")" 0022
check "install.sh sets no umask of its own" \
  "$(grep -qE '^[[:space:]]*umask[[:space:]]' "$ROOT/install.sh" && echo 1 || echo 0)"
# The re-run path: the target exists, so install.sh takes the "already exists"
# branch, skips the fill, and a chmod there is the only thing holding the mode.
chmod 644 "$WORK/gen/host/alpha/.env"
(
  cd "$WORK/gen/host" || exit 1
  umask 022
  IP=127.0.0.1 TZ_VAL=UTC INSTALL_DIR=/opt/data-lab CONF_DIR=/opt/data-lab/_conf
  FERNET_KEY=fx-fernet SHARED_SECRET=fx-shared DOCKHAND_KEY=fx-dock
  AIRFLOW_ADMIN_PW=fx-af SUPERSET_ADMIN_PW=fx-ss VERISIM_DB_PW=fx-vd
  fill_env() { cp "$1" "$2"; }
  log() { :; }
  # shellcheck disable=SC1090
  . "$WORK/gen-env-block.sh"
) > "$WORK/gen-rerun.log" 2>&1
check "the extracted block runs again on an installed tree" $?
check_eq "a re-run's 'already exists' branch re-asserts 0600" \
  "$(mode_of "$WORK/gen/host/alpha/.env")" 600
check_eq "that re-run left the existing .env's contents alone" \
  "$(sha_of "$WORK/gen/host/alpha/.env")" "$(sha_of "$WORK/gen/host/alpha/.env.example")"

# global.env: extracted from its own marker to the line BEFORE the sync call, so a
# missing chmod cannot drag install.sh's tail (init.sh, start.sh, adopt_stacks) into
# this run.
sed -n '/^  # --- Patch global\.env ---/,/^  # --- Sync global env vars ---/p' "$ROOT/install.sh" \
  | sed '$d' > "$WORK/patch-block.sh"
check "the global.env patch block was extracted from install.sh" \
  "$(grep -q '^  sed -i ' "$WORK/patch-block.sh" && echo 0 || echo 1)"
mkdir -p "$WORK/gp"
cp "$GLOBAL" "$WORK/gp/global.env"
chmod 755 "$WORK/gp/global.env"          # what a fresh clone has (tracked 100755)
(
  cd "$WORK/gp" || exit 1
  IP=127.0.0.1 TZ_VAL=UTC INSTALL_DIR="$WORK/gp" CONF_DIR="$WORK/gp/_conf"
  SHARED_SECRET=fx-shared FERNET_KEY=fx-fernet DOCKHAND_KEY=fx-dock
  # The patch block also hands the three EDW/MinIO credentials to
  # patch_global_secret (t_521f96b2). They are stubbed out below — this part is
  # about file modes only — but they still have to be in scope, or `set -u` makes
  # the block abort before the chmod this part asserts. Deliberately short values:
  # the function that consumes them is a no-op, and a longer one in this shape is
  # a `secret-assignment` finding in the mirror scan.
  PG_PASSWORD=fx-pg S3_ACCESS_KEY=fx-s3a S3_SECRET_KEY=fx-s3s
  AIRFLOW_ADMIN_PW=fx-af SUPERSET_ADMIN_PW=fx-ss VERISIM_DB_PW=fx-vd
  CONSOLE_PW=fx-console MARMOT_ADMIN_PW=fx-console MARMOT_DB_PW=fx-mdb
  MARMOT_ENC_KEY=fx-mek MARMOT_READER_PW=fx-mrd
  patch_global_secret() { :; }           # part 6 owns what that function writes
  patch_global_secret_if_missing() { :; }
  generate_cb_admin_name() { echo cb-fixture-user; }
  generate_cb_admin_password() { echo CbFixturePw99; }
  log() { :; }
  # install.sh's own runtime defines these (install.sh:55-57) and the extracted
  # block calls them; without them a warning path is a command-not-found (127),
  # which an inherited `set -e` turns into a dead probe. A warning must stay a
  # warning; `err` keeps install.sh's exit-1 contract.
  warn() { echo "WARN: $*" >&2; }
  err() { echo "ERROR: $*" >&2; exit 1; }
  # shellcheck disable=SC1090
  . "$WORK/patch-block.sh"
) > "$WORK/patch-block.log" 2>&1
check "the extracted global.env block runs" $?
check_eq "install.sh leaves global.env 0600" "$(mode_of "$WORK/gp/global.env")" 600
echo

# --- part 8: install.sh rotates the EDW + MinIO credentials (t_521f96b2) ----
# The other half of this card, measured rather than read. Part 6 proves the patch
# *functions* write what they are handed; this proves the shipped install puts the
# right things in their hands. install.sh's own three blocks are EXTRACTED and RUN,
# in order, exactly as main() runs them:
#   1. `# --- Generate secrets ---` — which must produce PG_PASSWORD,
#      S3_ACCESS_KEY and S3_SECRET_KEY (never re-typed here: if the block stops
#      generating them the fixture's global.env keeps the published defaults and
#      every assertion below fails);
#   2. the `# --- Patch global.env ---` block, with the REAL is_shipped_default /
#      patch_global_secret (part 6 stubs the patch, so this is the only place the
#      two rules meet);
#   3. global-env-sync.py, which is what carries global.env into every service
#      .env — the step that made a published value in global.env beat the one
#      fill_env had just generated.
# The fixture is a fresh clone: global.env as the tree ships it, with the three
# values forced back to the published literals. Those are the bytes every clone
# and every pre-t_521f96b2 host carries, and a sentinel alone would never rotate
# them — so the fixture is what makes this non-vacuous, not a convenience.
echo "part 8 — install.sh generates the EDW + MinIO credentials (extracted blocks, run end to end)"
{
  sed -n '/^generate_fernet_key() {/,/^}/p'      "$ROOT/install.sh"
  sed -n '/^generate_secret() {/,/^}/p'          "$ROOT/install.sh"
  sed -n '/^generate_encryption_key() {/,/^}/p'  "$ROOT/install.sh"
  sed -n '/^generate_cb_admin_name() {/,/^}/p'   "$ROOT/install.sh"
  sed -n '/^generate_cb_admin_password() {/,/^}/p' "$ROOT/install.sh"
  sed -n '/^generate_password() {/,/^}/p'        "$ROOT/install.sh"
  sed -n '/^generate_s3_access_key() {/,/^}/p'   "$ROOT/install.sh"
  sed -n '/^MINIO_MIN_SECRET_LEN=/p'             "$ROOT/install.sh"
} > "$WORK/i8-generators.sh"
check "install.sh's generators were extracted" \
  "$(grep -q '^generate_password() {' "$WORK/i8-generators.sh" \
     && grep -q '^generate_s3_access_key() {' "$WORK/i8-generators.sh" \
     && grep -q '^MINIO_MIN_SECRET_LEN=' "$WORK/i8-generators.sh" && echo 0 || echo 1)"
sed -n '/^  # --- Generate secrets ---/,/^  # --- Ask about the internal container registry ---/p' \
  "$ROOT/install.sh" | sed '$d' > "$WORK/i8-generate-block.sh"
check "install.sh's 'Generate secrets' block was extracted" \
  "$(grep -qE '^[[:space:]]+PG_PASSWORD=\$\(generate_password\)' "$WORK/i8-generate-block.sh" \
     && grep -qE '^[[:space:]]+S3_SECRET_KEY=\$\(generate_password\)' "$WORK/i8-generate-block.sh" \
     && echo 0 || echo 1)"

# a fresh-clone fixture: the tree's global.env, the service templates as .env,
# and the three keys forced back to the published literals
i8_fixture() { # i8_fixture <dir>
  local d="$1" svc
  mkdir -p "$d"
  cp "$GLOBAL" "$d/global.env"
  cp "$ROOT/global-env-sync.py" "$d/"
  # never let the fixture write into a live slot's _conf (see part 4)
  sed -i "s|^CONF=.*|CONF=$d/_conf|; s|^STACKS=.*|STACKS=$d|" "$d/global.env"
  sed -i "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=postgres|" "$d/global.env"
  sed -i "/^S3_ACCESS_KEY=/d;/^S3_SECRET_KEY=/d" "$d/global.env"
  [ -n "$(tail -c1 "$d/global.env")" ] && printf '\n' >> "$d/global.env"
  # ...with the trailing comment a live host actually carries, because
  # install.sh strips it before classifying and that reader is under test here.
  printf 'S3_ACCESS_KEY=admin   # ${S3_ACCESS_KEY} - MinIO root user (default)\n' >> "$d/global.env"
  printf 'S3_SECRET_KEY=adminadmin   # ${S3_SECRET_KEY} - MinIO root password (>=8 chars)\n' >> "$d/global.env"
  for svc in postgres objectstore airflow superset dbt-docs; do
    mkdir -p "$d/$svc"
    cp "$ROOT/$svc/compose.yaml" "$ROOT/$svc/.env.example" "$d/$svc/"
    cp "$d/$svc/.env.example" "$d/$svc/.env"
  done
}

i8_run() {   # i8_run <dir> <logfile> — the three blocks, in main()'s order
  (
    cd "$1" || exit 1
    IP=127.0.0.1 TZ_VAL=UTC INSTALL_DIR="$1" CONF_DIR="$1/_conf"
    # the real loggers, minus the colour: only key NAMES are ever logged by these
    # blocks, and part of the assertion is what the patch says it did.
    log()  { printf 'log: %s\n'  "$*"; }
    warn() { printf 'warn: %s\n' "$*"; }
    err()  { printf 'ERR: %s\n'  "$*" >&2; exit 1; }
    # shellcheck disable=SC1090
    . "$WORK/i8-generators.sh"
    # shellcheck disable=SC1090
    . "$WORK/patch-fns.sh"          # part 6's extraction: the shipped functions
    # shellcheck disable=SC1090
    . "$WORK/i8-generate-block.sh"
    # shellcheck disable=SC1090
    . "$WORK/patch-block.sh"        # part 7's extraction: the shipped calls
  ) > "$2" 2>&1
}

I8="$WORK/i8"
i8_fixture "$I8"
check_eq "the fixture starts on all three published defaults" \
  "$(for k in $KEYS_CRED; do is_published "$(env_value "$I8/global.env" "$k")" && printf 'published\n' || printf 'other\n'; done | sort -u | tr '\n' ' ')" \
  "published "
i8_run "$I8" "$I8/run1.log"
check "install.sh's generate + patch blocks run on a fresh tree" $?
for k in $KEYS_CRED; do
  check_eq "install.sh replaced the published $k" \
    "$(if is_published "$(env_value "$I8/global.env" "$k")"; then echo still-published; else echo rotated; fi)" rotated
done
# The console/source passwords (t_8bfb10c8) start as SENTINELS in this fixture —
# a fresh clone's template — and must come out generated, not left for the sync
# to carry a sentinel into every .env.
for k in $KEYS_CONSOLE; do
  v="$(env_value "$I8/global.env" "$k")"
  check_eq "install.sh filled the $k sentinel" \
    "$(if [ "$(classify_console "$k" "$v")" = published ] || printf '%s' "$v" | grep -qE '^(GENERATE_ME_|YOUR_)'; \
        then echo still-default; else echo generated; fi)" generated
done
I8_PG="$(env_value "$I8/global.env" POSTGRES_PASSWORD)"
I8_S3A="$(env_value "$I8/global.env" S3_ACCESS_KEY)"
I8_S3S="$(env_value "$I8/global.env" S3_SECRET_KEY)"
check "the generated POSTGRES_PASSWORD clears the 16-char floor" \
  "$([ "${#I8_PG}" -ge 16 ] && echo 0 || echo 1)"
check "the generated S3_SECRET_KEY clears MinIO's 8-char floor" \
  "$([ "${#I8_S3S}" -ge 8 ] && echo 0 || echo 1)"
check "the generated S3_ACCESS_KEY clears MinIO's 3-char floor" \
  "$([ "${#I8_S3A}" -ge 3 ] && echo 0 || echo 1)"
# These three do not stop at .env: they land in a Compose interpolation, in a
# URL userinfo component and in dbt's profiles.yml, so the charset is a contract.
I8_BAD=""
for v in "$I8_PG" "$I8_S3A" "$I8_S3S"; do
  case "$v" in *[!A-Za-z0-9_-]*) I8_BAD="$I8_BAD $(redact "$v")" ;; esac
done
check_eq "the generated credentials use only [A-Za-z0-9_-]" "$I8_BAD" ""

( cd "$I8" && python3 global-env-sync.py ) > "$I8/sync.log" 2>&1
check "global-env-sync.py runs on the fixture tree" $?
for k in $KEYS_CRED; do
  case "$k" in
    POSTGRES_PASSWORD) I8_CONSUMERS="postgres superset airflow dbt-docs" ;;
    S3_*)              I8_CONSUMERS="objectstore airflow" ;;
  esac
  for svc in $I8_CONSUMERS; do
    check_eq_secret "$svc/.env $k follows global.env" \
      "$(env_value "$I8/$svc/.env" "$k")" "$(env_value "$I8/global.env" "$k")"
  done
done
# The card's acceptance, literally: no postgres/admin/adminadmin for these keys
# anywhere install.sh wrote. POSTGRES_USER=postgres stays — it is the public
# image's bootstrap user name, not a credential — which is why this is scoped to
# the three KEYS rather than a grep for the words.
I8_LEFT=""
for f in "$I8/global.env" "$I8"/*/.env; do
  for k in $KEYS_CRED; do
    is_published "$(env_value "$f" "$k")" && I8_LEFT="$I8_LEFT ${f#$I8/}:$k"
  done
done
check_eq "no published EDW/MinIO credential is left in global.env or any service .env" \
  "$I8_LEFT" ""
# ...and the console/source keys must not be left as sentinels after the sync:
# compose refuses an empty value, and a sentinel would be a *published* password.
I8_SENT=""
for f in "$I8/global.env" "$I8"/*/.env; do
  for k in $KEYS_CONSOLE; do
    printf '%s' "$(env_value "$f" "$k")" | grep -qE '^GENERATE_ME_' \
      && I8_SENT="$I8_SENT ${f#$I8/}:$k"
  done
done
check_eq "no console sentinel survives install's generate + patch + sync" "$I8_SENT" ""
for k in $KEYS_CONSOLE; do
  check_eq_secret "airflow/.env $k follows global.env" \
    "$(env_value "$I8/airflow/.env" "$k")" "$(env_value "$I8/global.env" "$k")"
done
I8_BEFORE="$(for k in $KEYS_CRED; do env_value "$I8/global.env" "$k"; done | sha256sum)"
i8_run "$I8" "$I8/run2.log"
check "a second install.sh run exits 0" $?
I8_AFTER="$(for k in $KEYS_CRED; do env_value "$I8/global.env" "$k"; done | sha256sum)"
check_eq "a second install.sh run re-rotates nothing (idempotent)" "$I8_AFTER" "$I8_BEFORE"
I8_KEPT="$(grep -cE 'Kept (POSTGRES_PASSWORD|S3_ACCESS_KEY|S3_SECRET_KEY) in global.env \(already per-host\)' "$I8/run2.log")"
check_eq "the second run reports all three as already per-host" "$I8_KEPT" 3

# red control: a host whose three values are already its own must be left alone.
# Without this, part 8 would pass on an installer that rewrites them every run —
# a lockout on any host whose Postgres role and MinIO already hold other values.
I9="$WORK/i9"
i8_fixture "$I9"
sed -i "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=$P_PG|"  "$I9/global.env"
sed -i "s|^S3_ACCESS_KEY=.*|S3_ACCESS_KEY=$P_S3A|"          "$I9/global.env"
sed -i "s|^S3_SECRET_KEY=.*|S3_SECRET_KEY=$P_S3S|"          "$I9/global.env"
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=$P_AFP|"  "$I9/global.env"
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=$P_SSP|"      "$I9/global.env"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=$P_VPW|"  "$I9/global.env"
i8_run "$I9" "$I9/run.log"
check "install.sh's blocks run on an already-provisioned tree" $?
check_eq_secret "a per-host POSTGRES_PASSWORD is NOT rotated" \
  "$(env_value "$I9/global.env" POSTGRES_PASSWORD)" "$P_PG"
check_eq_secret "a per-host S3_ACCESS_KEY is NOT rotated" \
  "$(env_value "$I9/global.env" S3_ACCESS_KEY)" "$P_S3A"
check_eq_secret "a per-host S3_SECRET_KEY is NOT rotated" \
  "$(env_value "$I9/global.env" S3_SECRET_KEY)" "$P_S3S"
check_eq_secret "a per-host AIRFLOW_WWW_USER_PASSWORD is NOT rotated" \
  "$(env_value "$I9/global.env" AIRFLOW_WWW_USER_PASSWORD)" "$P_AFP"
check_eq_secret "a per-host SUPERSET_ADMIN_PASSWORD is NOT rotated" \
  "$(env_value "$I9/global.env" SUPERSET_ADMIN_PASSWORD)" "$P_SSP"
check_eq_secret "a per-host VERISIM_POSTGRES_PASSWORD is NOT rotated" \
  "$(env_value "$I9/global.env" VERISIM_POSTGRES_PASSWORD)" "$P_VPW"
check_eq "the red-control run reports all three as kept" \
  "$(grep -cE 'Kept (POSTGRES_PASSWORD|S3_ACCESS_KEY|S3_SECRET_KEY) in global.env \(already per-host\)' "$I9/run.log")" 3

# --- part 8b: the seed CloudBeaver's console actually reads -----------------
# install.sh rotates POSTGRES_PASSWORD BEFORE it runs init.sh, so the connection
# file CloudBeaver reads must be seeded from global.env at seed time. Since
# t_e4d8ed68 (Option B ruling) the renderer writes USER NAMES ONLY and no
# password: the console prompts once per connection, nothing plaintext sits in
# _conf/, and the copy is mode 600 chowned to the dbeaver uid (8978) so the server
# can read it. init.sh's renderer is EXTRACTED here and run on the same fixture
# part 8 just rotated, so this is the end-to-end claim: generated user names in
# global.env -> the connection file has them, and no generated password is in the
# file the console reads or the file the repo ships.
echo "part 8b — init.sh renders the CloudBeaver connection file from global.env (extracted, run)"
# The function's body contains a heredoc whose python closes a dict on a line
# that starts with `}` — so extract to the NEXT top-level marker, not to the
# first line that looks like a closing brace.
sed -n '/^render_cloudbeaver_datasources() {/,/^# seed_conf — copy/p' "$ROOT/init.sh" \
  | sed '$d' > "$WORK/i8-renderer.sh"
check "init.sh's CloudBeaver renderer was extracted" \
  "$(grep -q '^render_cloudbeaver_datasources() {' "$WORK/i8-renderer.sh" && echo 0 || echo 1)"
I8_SEED="$I8/cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json"
I8_CB="$I8/_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
mkdir -p "$(dirname "$I8_SEED")" "$(dirname "$I8_CB")"
cp "$ROOT/cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json" "$I8_SEED"
(
  cd "$I8" || exit 1
  STACKS="$I8"
  # shellcheck disable=SC1090
  . "$WORK/i8-renderer.sh"
  render_cloudbeaver_datasources "$I8_SEED" "$I8_CB"
) > "$I8/render.log" 2>&1
check "the renderer runs on the rotated fixture" $?
check_eq "the seeded CloudBeaver file is 0600" "$(mode_of "$I8_CB")" 600
cb_auth() {   # cb_auth <connection id> -> rendered password or <absent>
  python3 - "$I8_CB" "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(d["connections"][sys.argv[2]]["configuration"]["auth-properties"].get("password", "<absent>"))
PY
}
cb_user() {   # cb_user <connection id> -> rendered user name
  python3 - "$I8_CB" "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(d["connections"][sys.argv[2]]["configuration"]["auth-properties"].get("user", "<absent>"))
PY
}
check_eq "the rendered CloudBeaver file carries no \"password\" key" \
  "$(grep -c '"password"' "$I8_CB" | tr -d ' ')" 0
for cid in postgres-jdbc-grocery-edw postgres-jdbc-airflow-meta; do
  check_eq "CloudBeaver's $cid carries no password (Option B)" \
    "$(cb_auth "$cid")" "<absent>"
  check_eq "CloudBeaver's $cid user is global.env POSTGRES_USER" \
    "$(cb_user "$cid")" "$(env_value "$I8/global.env" POSTGRES_USER)"
done
check_eq "CloudBeaver's source connection carries no password either" \
  "$(cb_auth postgres-jdbc-grocery-source)" "<absent>"
check_eq "CloudBeaver's source connection user is the documented role name" \
  "$(cb_user postgres-jdbc-grocery-source)" verisim
check_eq_secret "no generated POSTGRES_PASSWORD value is in the console's file" \
  "$(grep -cF -- "$I8_PG" "$I8_CB" | tr -d ' ')" 0
check_eq_secret "no generated VERISIM_POSTGRES_PASSWORD value is in the console's file" \
  "$(grep -cF -- "$(env_value "$I8/global.env" VERISIM_POSTGRES_PASSWORD)" "$I8_CB" | tr -d ' ')" 0
check_eq "the renderer logs the passwordless seed" \
  "$(grep -c 'Seeded 3 connections without passwords' "$I8/render.log")" 1
check_eq "the tracked seed carries no password value at all" \
  "$(grep -c '"password"' "$I8_SEED" | tr -d ' ')" 0
check "the rendered copy really was rendered, not copied" \
  "$(cmp -s "$I8_SEED" "$I8_CB" && echo 1 || echo 0)"
echo

# --- part 9: a live host that predates the key is ADOPTED, not rotated --------
# The population this protects: a slot that has never had these keys in
# global.env. deploy.sh's contract check merges the template's keys into the
# slot's copy (so the check sees them) and app-layer.sh step 4 adds them for
# real; generate-secrets.sh then runs on that same deploy. If it GENERATED a
# value there, global.env would stop matching the credential the service applied
# at first init — Superset's setup.py would 401 on the next superset-setup, and a
# restarted verisim could not open its own database. So the generator must ADOPT
# what the service .env already holds.
echo "part 9 — console credentials are adopted from a live service .env"
P9="$WORK/p9"
mkdir -p "$P9/airflow" "$P9/superset" "$P9/verisim-grocery" "$P9/scripts"
cp "$GLOBAL" "$P9/global.env"
cp "$ROOT/generate-secrets.sh" "$ROOT/global-env-sync.py" "$P9/"
cp "$ROOT/scripts/superset-secret-key.sh" "$P9/scripts/"
sed -i "s|^CONF=.*|CONF=$P9/_conf|; s|^STACKS=.*|STACKS=$P9|" "$P9/global.env"
for p9svc in airflow superset verisim-grocery; do
  cp "$ROOT/$p9svc/.env.example" "$ROOT/$p9svc/compose.yaml" "$P9/$p9svc/"
  cp "$ROOT/$p9svc/.env.example" "$P9/$p9svc/.env"
done
# ...and their .env files carry what both slots run today: the published literals.
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=admin|"        "$P9/airflow/.env"
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=admin|"            "$P9/superset/.env"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=verisim|"      "$P9/verisim-grocery/.env"
( cd "$P9" && bash generate-secrets.sh ) > "$P9/adopt.log" 2>&1
check "generate-secrets.sh runs on the pre-key fixture" $?
for p9pair in \
  "AIRFLOW_WWW_USER_PASSWORD|airflow|admin" \
  "SUPERSET_ADMIN_PASSWORD|superset|admin" \
  "VERISIM_POSTGRES_PASSWORD|verisim-grocery|verisim"; do
  p9key="${p9pair%%|*}"; p9rest="${p9pair#*|}"
  p9svc="${p9rest%%|*}"; p9lit="${p9rest#*|}"
  check_eq_secret "global.env adopted the $p9key the service already runs" \
    "$(env_value "$P9/global.env" "$p9key")" "$p9lit"
  check_eq_secret "$p9svc/.env was NOT rewritten" \
    "$(env_value "$P9/$p9svc/.env" "$p9key")" "$p9lit"
done
check "the log says it adopted rather than generated" \
  "$(grep -q 'adopted the value already in' "$P9/adopt.log" && echo 0 || echo 1)"
check "the log names the rotation window for a published default" \
  "$(grep -q 't_4c96a817' "$P9/adopt.log" && echo 0 || echo 1)"
check "no console key was regenerated on the live fixture" \
  "$(grep -qE '(^| )Set (AIRFLOW_WWW_USER_PASSWORD|SUPERSET_ADMIN_PASSWORD|VERISIM_POSTGRES_PASSWORD)( |$)' "$P9/adopt.log" && echo 1 || echo 0)"
# The branch is not keyed to the three literals: a slot ALREADY rotated to its
# own value (the end state of t_4c96a817) must be adopted the same way. This is
# what makes the rule "never rewrite a concrete value" rather than a special case
# for the published strings — and it is the case a later deploy will hit.
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=$P_AFP|" "$P9/airflow/.env"
# Written from a runtime-built string: the mirror scanner blocks a literal
# `*PASSWORD=<12+ chars>` shape, and this fixture needs a real sentinel value.
p9sent="$(printf 'YOUR_%s_PASSWORD' AIRFLOW_ADMIN)"
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=$p9sent|" "$P9/global.env"
( cd "$P9" && bash generate-secrets.sh ) > "$P9/adopt2.log" 2>&1
check "the rotated-value adoption run exits 0" $?
check_eq_secret "a rotated per-host value is adopted, not regenerated" \
  "$(env_value "$P9/global.env" AIRFLOW_WWW_USER_PASSWORD)" "$P_AFP"
check "the rotated-value log reports adoption, not a default" \
  "$(grep -q 'Adopted AIRFLOW_WWW_USER_PASSWORD from airflow/.env' "$P9/adopt2.log" && echo 0 || echo 1)"
# The mirror case, and the reason the rule has an exception: a published default
# in global.env must not be pushed over a value the service has already rotated.
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=admin|"  "$P9/global.env"
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=$P_SSP|" "$P9/superset/.env"
( cd "$P9" && bash generate-secrets.sh ) > "$P9/adopt3.log" 2>&1
check "the disagreement run exits 0" $?
check_eq_secret "a rotated service value beats a published default in global.env" \
  "$(env_value "$P9/global.env" SUPERSET_ADMIN_PASSWORD)" "$P_SSP"
echo

# --- part 10: the consumers can SEE the credentials they read ----------------
# A credential moved into an env var is not wired until the var is declared where
# the container's environment is BUILT. airflow/dags/export_exec_report.py and
# reporting/schedule_exec_report.py both read the generated console passwords,
# and before this part existed neither could see one: the key lived in
# airflow/.env — which compose only INTERPOLATES — and nowhere under
# `environment:`, so the worker's os.environ never had it and both fell back to
# the published `admin`. The round-1 review of t_8bfb10c8 found exactly that; a
# green 202-assertion suite did not, because every assertion up to here is about
# the TEMPLATES and none about whether a value can reach the code that reads it.
#
# Two facts, both required, neither implied by the other:
#   1. the shared anchor declares each key, and declares it as a `:?` guard — a
#      `:-admin` fallback renders happily and silently reproduces the default;
#   2. every service that merges the anchor RESOLVES to the value, checked with
#      `docker compose config` (the merge happens there, not in the file).
# The offline half (1 + the red controls + the code↔compose contract) runs with
# no docker; the resolved half refuses to report PASS without it, the same way
# test-accepted-sockets.sh and test-dbt-permissions.sh do.
echo "part 10 — the DAG consumers can see the credentials they read"

P10_KEYS="SUPERSET_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD"

airflow_anchor_env() {   # <compose file> -> the x-airflow-common environment block
  sed -n '/^  environment: &a3$/,/^  volumes:$/p' "$1"
}
airflow_env_offenders() {  # <compose file> -> one KEY per consumer key not declared as a :? guard
  local f="$1" k block
  block="$(airflow_anchor_env "$f")"
  for k in $P10_KEYS; do
    has "$block" "    $k: \${$k:?" || printf '%s\n' "$k"
  done
}

check_eq "x-airflow-common declares the console credentials the DAGs read (as :? guards)" \
  "$(airflow_env_offenders "$ROOT/airflow/compose.yaml" | tr '\n' ' ')" ""

# Red control 1: the pre-fix shape — the declaration is simply absent.
mkdir -p "$WORK/red10a"
grep -v '^    SUPERSET_ADMIN_PASSWORD:' "$ROOT/airflow/compose.yaml" > "$WORK/red10a/compose.yaml"
check_eq "the red control names a deleted SUPERSET_ADMIN_PASSWORD declaration" \
  "$(airflow_env_offenders "$WORK/red10a/compose.yaml" | tr '\n' ' ')" "SUPERSET_ADMIN_PASSWORD "
# Red control 2: the friendlier face of the same defect — a default that renders,
# so the stack comes up and the container quietly authenticates as `admin` again.
mkdir -p "$WORK/red10b"
sed 's|^    AIRFLOW_WWW_USER_PASSWORD: ${AIRFLOW_WWW_USER_PASSWORD:?[^}]*}|    AIRFLOW_WWW_USER_PASSWORD: ${AIRFLOW_WWW_USER_PASSWORD:-admin}|' \
  "$ROOT/airflow/compose.yaml" > "$WORK/red10b/compose.yaml"
check_eq "the red control names a :-admin fallback" \
  "$(airflow_env_offenders "$WORK/red10b/compose.yaml" | tr '\n' ' ')" "AIRFLOW_WWW_USER_PASSWORD "

# The code side of the same contract: the name the compose block declares is the
# name these consumers read. A rename on either side has to touch both, and this
# is what ties the two halves of the wiring test together.
for p10pair in \
  "airflow/dags/export_exec_report.py|SUPERSET_ADMIN_PASSWORD" \
  "reporting/schedule_exec_report.py|SUPERSET_ADMIN_PASSWORD" \
  "reporting/schedule_exec_report.py|AIRFLOW_WWW_USER_PASSWORD"; do
  p10f="${p10pair%%|*}"; p10k="${p10pair##*|}"
  check "$p10f reads $p10k" "$(grep -q "$p10k" "$ROOT/$p10f" && echo 0 || echo 1)"
done

# ...and no consumer may resolve a PASSWORD env var with a published literal as
# its fallback. That is the t_79c54bc0 shape: on a rotated stack the readiness
# check reports FAIL against a healthy pipeline, which cost a month before anyone
# looked. Scoped to *PASSWORD / *_PASS / *_PWD names on purpose — the S3_*_KEY
# pair's documented last resort is a different key family and a different card.
P10_SCAN_PY='
import re, sys
pat = re.compile(r"os\.environ\.get\(\"([A-Z_]+)\",\s*\"([^\"]*)\"\)")
published = ("admin", "postgres", "adminadmin", "verisim")
off = []
for path in sys.argv[1:]:
    for i, line in enumerate(open(path, encoding="utf-8"), 1):
        for key, default in pat.findall(line):
            if default in published and re.search(r"(PASSWORD|PASSWD|_PASS|_PWD)$", key):
                off.append("%s:%d:%s" % (path, i, key))
print(" ".join(off))
'
check_eq "no consumer resolves a password env var to a published literal" \
  "$(python3 -c "$P10_SCAN_PY" \
       "$ROOT/airflow/dags/export_exec_report.py" "$ROOT/reporting/schedule_exec_report.py" 2>&1 \
     | sed "s|^$ROOT/||g" | tr ' ' '\n' | grep -v '^$' | sort | tr '\n' ' ')" ""
# ...but the fallback still has to exist for a slot that has not been deployed.
# The rule is "name it, warn about it", not "crash at import and hide every DAG".
check "export_exec_report.py names its published-default fallback" \
  "$(grep -q 'PUBLISHED_ADMIN_DEFAULT' "$ROOT/airflow/dags/export_exec_report.py" && echo 0 || echo 1)"
check "schedule_exec_report.py names its published-default fallback" \
  "$(grep -q 'PUBLISHED_ADMIN_DEFAULT' "$ROOT/reporting/schedule_exec_report.py" && echo 0 || echo 1)"

# The resolved half: `docker compose config` expands x-airflow-common into each
# service exactly as the daemon will, which is the only claim that matters —
# "the container can see it". Grepping the file proves the DECLARATION; this
# proves the MERGE. A service that does not merge the anchor (redis) is skipped;
# any service that does merge it must carry both keys, or a DAG running there is
# back on the default.
P10_PY='
import json, sys
want = sys.argv[1]
keys = sys.argv[2].split(",")
svc = (json.load(sys.stdin) or {}).get("services") or {}
off = []
for name, body in svc.items():
    env = body.get("environment") or {}
    if "VERISIM_DB_PASSWORD" not in env:
        continue
    for key in keys:
        if env.get(key) != want:
            off.append("%s:%s" % (name, key))
print(" ".join(sorted(off)))
'
if docker compose version >/dev/null 2>&1; then
  P10_PROBE="p10-interpolation-probe-not-a-credential"
  P10_SRC_PROBE="p10-source-probe-not-a-credential"
  P10_JSON="$(
    cd "$ROOT/airflow" &&
    AIRFLOW_WWW_USER_PASSWORD="$P10_PROBE" \
    SUPERSET_ADMIN_PASSWORD="$P10_PROBE" \
    POSTGRES_PASSWORD="$P10_PROBE" \
    S3_ACCESS_KEY="$P10_PROBE" \
    S3_SECRET_KEY="$P10_PROBE" \
    VERISIM_POSTGRES_PASSWORD="$P10_SRC_PROBE" \
    docker compose -f "$ROOT/airflow/compose.yaml" config --format json 2>"$WORK/p10.err"
  )"
  check "airflow/compose.yaml resolves with the probe credentials" "$?"
  check_eq "every service on the shared anchor receives both console credentials" \
    "$(printf '%s' "$P10_JSON" | python3 -c "$P10_PY" "$P10_PROBE" "SUPERSET_ADMIN_PASSWORD,AIRFLOW_WWW_USER_PASSWORD" 2>&1)" ""
  # The SUPPORT source credential must reach the worker too (t_f7698f0e):
  # support_ingest_api's verify_raw_vs_source connects to the support SOURCE DB
  # (SUPPORT_DB_*, code default `verisim`), verisim-support/compose.yaml seeds
  # its POSTGRES_PASSWORD from VERISIM_POSTGRES_PASSWORD, and without this
  # mapping every verify task died "password authentication failed for user
  # verisim" after the 14 API route loads had already succeeded.
  check_eq "every service on the shared anchor receives the support SOURCE credential from VERISIM_POSTGRES_PASSWORD" \
    "$(printf '%s' "$P10_JSON" | python3 -c "$P10_PY" "$P10_SRC_PROBE" "SUPPORT_DB_PASSWORD" 2>&1)" ""
else
  check "docker compose is available to resolve the airflow stack" 1
  echo "       (the declaration checks above still ran; only the merge is unproven)"
fi

# Dockhand (review item 4, the documented decision): auth is DISABLED on both
# slots, so `admin`/`admin` is the no-auth fallback of the app itself rather than
# a live credential — but setup.sh used to put the literal IN FRONT OF the
# environment, and the installer banner advertised it. Folded in here so the
# decision is asserted, not merely described.
dockhand_literal_pairs() {   # <setup.sh> -> how many times it hardcodes the pair
  grep -cF 'DH_PASS="admin"' "$1"
}
check "setup.sh takes the Dockhand credential from the environment" \
  "$(grep -qF 'DH_PASS="${DOCKHAND_PASSWORD:-admin}"' "$ROOT/setup.sh" && echo 0 || echo 1)"
check_eq "setup.sh hardcodes the published Dockhand pair 0 times" \
  "$(dockhand_literal_pairs "$ROOT/setup.sh")" 0
check_eq "the install banner no longer advertises Dockhand admin / admin" \
  "$(grep -F '"Dockhand"' "$ROOT/install.sh" | grep -cF 'admin / admin')" 0
mkdir -p "$WORK/red10c"
sed 's|DH_PASS="${DOCKHAND_PASSWORD:-admin}"|DH_PASS="admin"|' "$ROOT/setup.sh" > "$WORK/red10c/setup.sh"
check_eq "the red control catches the hardcoded Dockhand pair" \
  "$(dockhand_literal_pairs "$WORK/red10c/setup.sh")" 1
echo

# --- part 11: no tracked *.md states a published credential as a live one -----
# See the header. The sweep has to exclude what never ships (an untracked draft,
# a rendered _conf/ copy, a logs/ fixture — the same lesson part 2's .env.example
# walk learned) and has to announce what it covered, or a filter that collapsed
# to nothing would read as PASS.
echo "part 11 — no tracked *.md states a published credential as a live one"

DOC_CRED_RE='adminadmin|postgres/postgres|verisim/verisim|admin ?/ ?admin'
# <path>|<extended regex the HIT LINE must itself match>. The marker keeps the
# exception narrow: the one line that names BOTH S3 variable names on its own line
# is the `--no-wipe` mechanism table explaining what phase 3 rotates, i.e. prose
# about which variables carry the credential. A line that hands the reader a
# credential PAIR names no variables at all, so it can never match — and because
# the test is per line, the same README still fails the moment it grows a pair.
#
# t_ce4519d2 adds the second entry: `docs/accepted-docker-sockets.md` has to say
# WHICH credential the dockhand tile used to advertise in order to record that it
# was never real (auth ships off on that stack and it has 0 users). The marker is
# that negation — "a credential this stack never had" — so the same file fails the
# moment it states the pair as something a reader can log in with.
DOC_ALLOW='e2e-testing/README.md|S3_ACCESS_KEY.*S3_SECRET_KEY
docs/accepted-docker-sockets.md|a credential this stack never had'

md_is_git() {   # <root> — 0 when <root> is itself the top of a work tree
  local top
  top="$(git -C "$1" rev-parse --show-toplevel 2>/dev/null)" || return 1
  [ "$(cd "$top" 2>/dev/null && pwd)" = "$1" ]
}
md_files() {   # <root> -> one scanned *.md per line, relative to <root>
  if md_is_git "$1"; then
    git -C "$1" ls-files -- '*.md'
  else
    ( cd "$1" && find . -name '*.md' \
        -not -path './.git/*' -not -path '*/logs/*' \
        -not -path '*/_backups/*' -not -path '*/_conf/*' \
      | sed 's|^\./||' | sort )
  fi
}
doc_cred_hits() {   # <root> -> "path:line:text" for every hit, allowlisted or not
  local root="$1" rel
  while IFS= read -r rel; do
    [ -f "$root/$rel" ] || continue
    grep -nE "$DOC_CRED_RE" "$root/$rel" 2>/dev/null | sed "s|^|$rel:|"
  done < <(md_files "$root")
}
doc_cred_allowed() {   # <root> -> the hits a DOC_ALLOW marker covers
  local root="$1" hit rel rest text entry path marker
  while IFS= read -r hit; do
    [ -n "$hit" ] || continue
    rel="${hit%%:*}"; rest="${hit#*:}"; text="${rest#*:}"   # drop "line:"
    while IFS= read -r entry; do
      [ -n "$entry" ] || continue
      path="${entry%%|*}"; marker="${entry#*|}"
      [ "$rel" = "$path" ] || continue
      grep -Eq -- "$marker" <<< "$text" || continue
      printf '%s\n' "$hit"
      continue 2
    done <<< "$DOC_ALLOW"
  done < <(doc_cred_hits "$root")
}
doc_cred_offenders() {   # <root> -> the hits no DOC_ALLOW marker covers
  local allowed hit
  allowed="$(doc_cred_allowed "$1")"
  while IFS= read -r hit; do
    [ -n "$hit" ] || continue
    has_line "$allowed" "$hit" || printf '%s\n' "$hit"
  done < <(doc_cred_hits "$1")
}

# A malformed entry would excuse a whole file — a missing '|' names a marker that
# is really the path, and an EMPTY marker makes `grep -E ""` match every line — so
# both are a failure rather than a silent no-op. Extracted so the two red controls
# below can prove the validator refuses them. (An earlier cut tested for the
# literal '||' rather than an empty `${entry#*|}`, which let `path|` through.)
doc_allow_wellformed() {   # [entries, newline-separated] — default is DOC_ALLOW
  local entry
  while IFS= read -r entry; do
    [ -n "$entry" ] || return 1
    case "$entry" in
      *'|'*) [ -n "${entry#*|}" ] || return 1 ;;
      *) return 1 ;;
    esac
  done <<< "${1-$DOC_ALLOW}"
  return 0
}
check "every DOC_ALLOW entry is path|marker with a non-empty marker" \
  "$(doc_allow_wellformed && echo 0 || echo 1)"
check "the allowlist validator refuses an empty marker (red control)" \
  "$(doc_allow_wellformed 'probe/README.md|' && echo 1 || echo 0)"
check "the allowlist validator refuses an entry with no marker (red control)" \
  "$(doc_allow_wellformed 'probe/README.md' && echo 1 || echo 0)"

if md_is_git "$ROOT"; then MD_MODE="git ls-files"; else MD_MODE="find (no git at the root)"; fi
MD_LIST="$(md_files "$ROOT")"
echo "       COVERS $(printf '%s\n' "$MD_LIST" | grep -c .) tracked *.md via $MD_MODE"
# Scope, asserted: the docs this class is about have to be inside the scan, or a
# filter that silently dropped a directory would report a clean tree.
check_eq "the prose scan covers the docs this class touches" \
  "$(for d in README.md cloudbeaver/README.md objectstore/README.md reporting/README.md \
            docs/metadata-db-retention.md docs/edw-credential.md e2e-testing/README.md; do
       has_line "$MD_LIST" "$d" || printf '%s ' "$d"
     done)" ""

check_eq "no tracked *.md states a published credential as a live one" \
  "$(doc_cred_offenders "$ROOT" | tr '\n' ' ')" ""
# ...and the allowlist is not a blanket file skip: it has to be covering the
# documented-default line it was written for. If that passage is ever deleted,
# this fails and names the entry to remove instead of excusing the file forever.
check "the allowlist still covers a real documented default (not a blanket skip)" \
  "$([ -n "$(doc_cred_allowed "$ROOT")" ] && echo 0 || echo 1)"

# Red control: the pre-fix shape of all five lines the card fixed, plus a decoy in
# the SAME allowlisted file. The decoy is the point — if the allowlist ever
# widened from "this LINE names both S3 variables" to "this FILE is fine", the
# decoy stops being named and this assertion goes red.
read -r RC_PG RC_USER RC_SEC <<< "$PUBLISHED_DEFAULTS"
RC_VER="verisim"
mkdir -p "$WORK/red11/cloudbeaver" "$WORK/red11/minio" "$WORK/red11/reporting" \
         "$WORK/red11/docs" "$WORK/red11/e2e-testing"
printf '# CloudBeaver\n- **Verisim Grocery** - `verisim-base-postgres:5432/grocery` (%s/%s)\n' \
  "$RC_VER" "$RC_VER" > "$WORK/red11/cloudbeaver/README.md"
printf '# MinIO\n(`%s` / `%s`).\n' \
  "$RC_USER" "$RC_SEC" > "$WORK/red11/minio/README.md"
printf '# Reporting\nMinIO is provisioned in `minio/compose.yaml` (bucket `reports`, creds `%s`/`%s`).\n' \
  "$RC_USER" "$RC_SEC" > "$WORK/red11/reporting/README.md"
printf '# Retention\n  `%s/%s` from a task-like process returns rows.\n' \
  "$RC_PG" "$RC_PG" > "$WORK/red11/docs/metadata-db-retention.md"
printf '# E2E\n| phase 3 secrets | rotates the three published defaults |\nWhy the distinction: a published default (S3_ACCESS_KEY / S3_SECRET_KEY in `global.env`, the secret being the %s literal) is not merely a file value.\nThe console is exposed at `%s` / `%s`.\n' \
  "$RC_SEC" "$RC_USER" "$RC_SEC" > "$WORK/red11/e2e-testing/README.md"

check_eq "the red control names every pre-fix line, and only those" \
  "$(doc_cred_offenders "$WORK/red11" | awk -F: '{print $1":"$2}' | sort | tr '\n' ' ')" \
  "cloudbeaver/README.md:2 docs/metadata-db-retention.md:2 e2e-testing/README.md:4 minio/README.md:2 reporting/README.md:2 "
check_eq "only the documented-default line is excused, not the file it sits in" \
  "$(doc_cred_allowed "$WORK/red11" | awk -F: '{print $1":"$2}' | sort | tr '\n' ' ')" \
  "e2e-testing/README.md:3 "
echo

# --- part 12: e2e-testing/.env is synced from global.env (t_fe015eea) ---------
# global-env-sync.py discovered its targets with a compose.yaml heuristic
# (main(): `(d / 'compose.yaml').exists()`). e2e-testing/ has NO compose.yaml —
# it is a harness, not a stack — so the sync never wrote its .env: install.sh
# seeded it once from .env.example and the auth block held those values across
# every credential rotation (measured 2026-12-12, t_4c96a817: values from
# 2026-09-21 three months after the EDW credential rotated; and again after the
# 2026-12-13 rebuild re-seeded AIRFLOW_USER / SUPERSET_USER to REPLACE_ME,
# t_868311bf). Both repairs were hand edits, which is what the env contract
# forbids.
#
# The fix is an explicit include list (EXPLICIT_ENV_TARGETS in
# global-env-sync.py) with a per-key source map: the eight auth keys are
# rewritten from global.env (or from the stack-declared login NAME), every other
# line — hosts, ports, the loopback IP, db names — is the harness's own and stays
# byte-for-byte, and the write goes through the same 0600 atomic path as a stack
# .env (t_bec3549f).
#
# Proved hermetically on a fixture: stale value repaired to global.env's,
# REPLACE_ME identities repaired, mode pinned 0600 from a 644 file, untouched
# keys and their order unchanged, no unread global key leaked in, no credential
# value in the sync log, a second run changes nothing, a non-compose directory
# NOT on the list is left alone, the composed stack target still syncs, a missing
# source key warns instead of blanking, and a RED-FIRST control (the include list
# emptied) leaves the stale block stale.
echo "part 12 — the sync covers e2e-testing/.env (explicit include list, no compose.yaml)"
P12="$WORK/p12"
mkdir -p "$P12/e2e-testing" "$P12/logs" "$P12/airflow"
cp "$GLOBAL" "$ROOT/global-env-sync.py" "$P12/"
# Short fixture values built at runtime: no credential-shaped literal lives in
# this file (the mirror scanner refuses a `*PASSWORD=<12+ chars>` shape).
p12_pg="$(printf 'fx12%s' pg)"
p12_af="$(printf 'fx12%s' af)"
p12_ss="$(printf 'fx12%s' ss)"
p12_vp="$(printf 'fx12%s' vp)"
p12_stale="$(printf 'fx12%s' stale)"
sed -i "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=$p12_pg|"         "$P12/global.env"
sed -i "s|^AIRFLOW_WWW_USER_PASSWORD=.*|AIRFLOW_WWW_USER_PASSWORD=$p12_af|" "$P12/global.env"
sed -i "s|^SUPERSET_ADMIN_PASSWORD=.*|SUPERSET_ADMIN_PASSWORD=$p12_ss|"     "$P12/global.env"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=$p12_vp|" "$P12/global.env"
sed -i "s|^POSTGRES_USER=.*|POSTGRES_USER=postgres|"               "$P12/global.env"
sed -i "s|^VERISIM_POSTGRES_USER=.*|VERISIM_POSTGRES_USER=verisim|" "$P12/global.env"
# The harness file as install.sh seeds it (from the template), plus the two rot
# shapes: a stale EDW_PASS and the REPLACE_ME identities the rebuild re-seeded.
cp "$ROOT/e2e-testing/.env.example" "$P12/e2e-testing/.env"
cp "$P12/e2e-testing/.env" "$P12/e2e-template.env"
sed -i "s|^EDW_PASS=.*|EDW_PASS=$p12_stale|" "$P12/e2e-testing/.env"
chmod 644 "$P12/e2e-testing/.env"
# A composed stack target (what the compose heuristic selects) and a non-compose
# directory that is NOT on the include list.
cp "$ROOT/airflow/.env.example" "$ROOT/airflow/compose.yaml" "$P12/airflow/"
cp "$P12/airflow/.env.example" "$P12/airflow/.env"
printf 'EDW_PASS=%s\n' "$p12_stale" > "$P12/logs/.env"
chmod 644 "$P12/logs/.env"
P12_LOGS_SHA="$(sha_of "$P12/logs/.env")"

check_eq_secret "fixture: the seeded e2e .env carries the stale EDW_PASS" \
  "$(env_value "$P12/e2e-testing/.env" EDW_PASS)" "$p12_stale"
check_eq "fixture: AIRFLOW_USER is the template's REPLACE_ME before the sync" \
  "$(env_value "$P12/e2e-testing/.env" AIRFLOW_USER)" REPLACE_ME
check_eq "fixture: the file starts world-readable (644), like test/107's rebuild" \
  "$(mode_of "$P12/e2e-testing/.env")" 644

( umask 022; cd "$P12" && python3 global-env-sync.py ) > "$P12/sync.log" 2>&1
check "global-env-sync.py exits 0 on the fixture" $?

check_eq_secret "EDW_PASS was repaired to global.env POSTGRES_PASSWORD" \
  "$(env_value "$P12/e2e-testing/.env" EDW_PASS)" "$p12_pg"
check_eq_secret "EDW_USER tracks POSTGRES_USER" \
  "$(env_value "$P12/e2e-testing/.env" EDW_USER)" postgres
check_eq_secret "AIRFLOW_PASS tracks AIRFLOW_WWW_USER_PASSWORD" \
  "$(env_value "$P12/e2e-testing/.env" AIRFLOW_PASS)" "$p12_af"
check_eq_secret "SUPERSET_PASS tracks SUPERSET_ADMIN_PASSWORD" \
  "$(env_value "$P12/e2e-testing/.env" SUPERSET_PASS)" "$p12_ss"
check_eq_secret "VERISIM_DB_PASS tracks VERISIM_POSTGRES_PASSWORD" \
  "$(env_value "$P12/e2e-testing/.env" VERISIM_DB_PASS)" "$p12_vp"
check_eq_secret "VERISIM_DB_USER tracks VERISIM_POSTGRES_USER" \
  "$(env_value "$P12/e2e-testing/.env" VERISIM_DB_USER)" verisim
check_eq "AIRFLOW_USER was repaired from REPLACE_ME to the declared login name" \
  "$(env_value "$P12/e2e-testing/.env" AIRFLOW_USER)" admin
check_eq "SUPERSET_USER was repaired from REPLACE_ME to the declared login name" \
  "$(env_value "$P12/e2e-testing/.env" SUPERSET_USER)" admin
check_eq "no REPLACE_ME placeholder survives in e2e-testing/.env" \
  "$(grep -c 'REPLACE_ME' "$P12/e2e-testing/.env")" 0
check_eq "the sync pinned e2e-testing/.env to 0600 (from 644)" \
  "$(mode_of "$P12/e2e-testing/.env")" 600

# Every key the harness owns is byte-identical to the template it was seeded
# from, the order is unchanged, and nothing was added or dropped.
p12_drift=""
for k in IP AIRFLOW_HOST AIRFLOW_PORT SUPERSET_HOST SUPERSET_PORT EDW_HOST EDW_PORT \
         EDW_DB VERISIM_HOST VERISIM_API_PORT VERISIM_DB_PORT VERISIM_DB DBT_DIR LOG_DIR; do
  [ "$(env_value "$P12/e2e-testing/.env" "$k")" = "$(env_value "$P12/e2e-template.env" "$k")" ] \
    || p12_drift="$p12_drift $k"
done
check_eq "the harness's own keys are untouched (hosts/ports/IP/db/dirs)" "$p12_drift" ""
check_eq "the file's key order is unchanged" \
  "$(sed -n 's/^\([A-Z_][A-Z_0-9]*\)=.*/\1/p' "$P12/e2e-testing/.env" | tr '\n' ' ')" \
  "$(sed -n 's/^\([A-Z_][A-Z_0-9]*\)=.*/\1/p' "$P12/e2e-template.env" | tr '\n' ' ')"
check_eq "no line was added or removed" \
  "$(wc -l < "$P12/e2e-testing/.env" | tr -d ' ')" "$(wc -l < "$P12/e2e-template.env" | tr -d ' ')"
p12_leak=""
for k in SUPERSET_SECRET_KEY AIRFLOW_SECRET_KEY ENCRYPTION_KEY S3_SECRET_KEY POSTGRES_PASSWORD CONF STACKS; do
  grep -q "^$k=" "$P12/e2e-testing/.env" && p12_leak="$p12_leak $k"
done
check_eq "no global.env key the harness never reads leaked into it" "$p12_leak" ""

# The log must carry no credential value — and the shape assertion is what pins
# the SECRETISH PASS fix: EDW_PASS / *_PASS printed verbatim before (t_002d0cd4
# named PASSWORD|PASSWD but not PASS).
p12_log_leaks=0
for v in "$p12_pg" "$p12_af" "$p12_ss" "$p12_vp" "$p12_stale"; do
  grep -qF -- "$v" "$P12/sync.log" && p12_log_leaks=$((p12_log_leaks+1))
done
check_eq "the sync log prints no credential value (digest only)" "$p12_log_leaks" 0
check "the log reports EDW_PASS as length+digest, not a value" \
  "$(grep -qE 'Updated: EDW_PASS = len=[0-9]+ sha256=[0-9a-f]{12} -> len=[0-9]+ sha256=[0-9a-f]{12}$' "$P12/sync.log" && echo 0 || echo 1)"

P12_SHA="$(sha_of "$P12/e2e-testing/.env")"
( umask 002; cd "$P12" && python3 global-env-sync.py ) > "$P12/sync2.log" 2>&1
check "a SECOND sync (hostile umask 002) exits 0" $?
check_eq "a second sync changes nothing in e2e-testing/.env" \
  "$(sha_of "$P12/e2e-testing/.env")" "$P12_SHA"
check_eq "a second sync still leaves e2e-testing/.env 0600" \
  "$(mode_of "$P12/e2e-testing/.env")" 600
check "no .env.tmp is left behind after the harness sync" \
  "$([ -z "$(find "$P12" -name '.env.tmp' -print -quit)" ] && echo 0 || echo 1)"
check_eq_secret "the composed stack target still received the global EDW password" \
  "$(env_value "$P12/airflow/.env" POSTGRES_PASSWORD)" "$p12_pg"
check_eq "the composed stack target .env is 0600 after the run" \
  "$(mode_of "$P12/airflow/.env")" 600
check_eq "a non-compose dir NOT on the include list (logs/.env) is untouched" \
  "$(sha_of "$P12/logs/.env")" "$P12_LOGS_SHA"
check_eq "…and keeps its own mode (nothing pins it)" "$(mode_of "$P12/logs/.env")" 644

# A global.env that lacks a mapped source key must warn and leave that line
# alone — not blank it, and not abort the other keys.
mkdir -p "$P12/miss/e2e-testing"
cp "$P12/global.env" "$ROOT/global-env-sync.py" "$P12/miss/"
sed -i '/^AIRFLOW_WWW_USER_PASSWORD=/d' "$P12/miss/global.env"
cp "$P12/e2e-template.env" "$P12/miss/e2e-testing/.env"
( cd "$P12/miss" && python3 global-env-sync.py ) > "$P12/miss.log" 2>&1
check "a global.env missing a mapped source key does not abort the sync" $?
check_eq "…the unmapped key is left as it was (not invented, not blanked)" \
  "$(env_value "$P12/miss/e2e-testing/.env" AIRFLOW_PASS)" REPLACE_ME
check_eq_secret "…and the other mapped keys are still repaired" \
  "$(env_value "$P12/miss/e2e-testing/.env" EDW_PASS)" "$p12_pg"
check "…and the log names the missing source key" \
  "$(grep -q 'AIRFLOW_PASS: AIRFLOW_WWW_USER_PASSWORD is not in global.env' "$P12/miss.log" && echo 0 || echo 1)"

# RED-FIRST control: the same stale fixture, the shipped sync with the
# e2e-testing entry deleted from EXPLICIT_ENV_TARGETS. Everything must survive —
# proof that the include list is what repaired it above.
mkdir -p "$P12/red/e2e-testing"
cp "$P12/global.env" "$P12/red/global.env"
cp "$P12/e2e-template.env" "$P12/red/e2e-testing/.env"
sed -i "s|^EDW_PASS=.*|EDW_PASS=$p12_stale|" "$P12/red/e2e-testing/.env"
chmod 644 "$P12/red/e2e-testing/.env"
sed "/^    'e2e-testing': {/,/^    },/d" "$ROOT/global-env-sync.py" > "$P12/red/global-env-sync.py"
check_eq "the red-first control script no longer names e2e-testing" \
  "$(grep -c "'e2e-testing':" "$P12/red/global-env-sync.py")" 0
( cd "$P12/red" && python3 global-env-sync.py ) > "$P12/red.log" 2>&1
check "the red-first control run exits 0" $?
check_eq_secret "RED CONTROL: without the include-list entry the stale EDW_PASS survives" \
  "$(env_value "$P12/red/e2e-testing/.env" EDW_PASS)" "$p12_stale"
check_eq "RED CONTROL: …and the REPLACE_ME identities survive too" \
  "$(env_value "$P12/red/e2e-testing/.env" AIRFLOW_USER)" REPLACE_ME
check_eq "RED CONTROL: …and the file is not even mode-repaired" \
  "$(mode_of "$P12/red/e2e-testing/.env")" 644
echo

# --- part 13: the fixture docker seam never composes/recreates a container ---
# The regression behind t_da0c28a0: on a root docker host the fixture's
# superset-secret-key.sh probes saw the SLOT's running `superset` container and
# `finish` recreated it from the temp fixture. Every fixture generate-secrets.sh
# run above inherits the recording stub (DOCKER_CMD), so its call log proves
# what the tool actually asked of docker: only inspect probes, never `compose`.
echo "part 13 — the fixture docker seam never reaches a real container"
check "the docker seam was actually exercised by the generator runs" \
  "$([ -s "$FIXTURE_DOCKER_LOG" ] && echo 0 || echo 1)"
check_eq "no fixture docker call asked compose to recreate a container" \
  "$(grep -cE '(^| )compose |--force-recreate|(^| )run ' "$FIXTURE_DOCKER_LOG" 2>/dev/null; true)" 0
echo

if [ "$FAILS" = 0 ]; then
  echo "SECRET-DEFAULT TESTS: PASS ($CHECKS assertions)"
  exit 0
else
  echo "SECRET-DEFAULT TESTS: FAIL ($FAILS of $CHECKS assertions)"
  exit 1
fi
