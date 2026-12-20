#!/bin/bash
# =============================================================================
# Stack Deploy Init Script
# Run on a fresh machine (or to wipe and reinitialize _conf/).
# Prompts to delete existing _conf/ directories before recreating them.
# After seeding, use start.sh / stop.sh to bring stacks online/offline.
# =============================================================================

# Exit immediately if any command fails.
set -e

# Derive absolute paths from this script's own location so the script works
# regardless of where the repo was cloned (e.g. /opt/data-lab or /opt/stacks).
#   STACKS = the repo root directory (where this script lives)
#   CONF   = the runtime data directory, inside the repo root (_conf/)
#            (e.g. repo at /opt/data-lab → conf at /opt/data-lab/_conf)
STACKS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONF="$STACKS/_conf"

# -----------------------------------------------------------------------------
# --wipe — opt in to deleting _conf/ without an interactive prompt.
#
# Before this flag existed, the only way to say "yes" was to be at a terminal and
# type it, but the wipe fired on EMPTY input (see confirm() below), so a
# non-interactive run wiped by accident. This flag makes the destructive choice
# explicit and greppable, so a caller that means it can say so, and an auditor
# looking for "does anything delete the EDW" can see the answer is "only with
# --wipe, or at a real prompt".
# -----------------------------------------------------------------------------
WIPE_CONF=0
# --seed-only: re-run ONLY the seed section (t_c469e624). This is the repair for
# "the tree moved but _conf/ still holds the old copies" — the case where a
# refresh of /opt/data-lab looks applied while superset keeps executing
# _conf/superset/superset_config.py. It never wipes, never prompts, and never
# touches anything outside the seeded set.
SEED_ONLY=0
# --seed-manifest: print the seeded set and exit, writing nothing. Read by
# scripts/check-conf-drift.sh, so the report and the copy cannot disagree.
SEED_MANIFEST=0
for arg in "$@"; do
    case "$arg" in
        --wipe) WIPE_CONF=1 ;;
        --seed-only) SEED_ONLY=1 ;;
        --seed-manifest) SEED_MANIFEST=1 ;;
        -h|--help)
            sed -n '2,7p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            echo
            echo "Usage: init.sh [--wipe] [--seed-only] [--seed-manifest]"
            echo
            echo "  --wipe   delete existing _conf/ directories without prompting."
            echo "           Without it, a non-interactive run NEVER wipes (it keeps"
            echo "           existing data); an interactive run asks as before."
            echo "  --seed-only     re-seed _conf/ from this tree and nothing else: no"
            echo "                  wipe, no prompt, no runtime dirs, no TLS, no dbt"
            echo "                  modes. Safe on a live slot. The stack reads the"
            echo "                  COPIES in _conf/, so a repo change reaches a"
            echo "                  container only after this runs (and, for a file"
            echo "                  read at start-up, after the service restarts)."
            echo "                  --wipe is ignored when --seed-only is given."
            echo "  --seed-manifest print the seeded set (source<TAB>destination,"
            echo "                  relative to the repo root and to _conf/) and exit."
            echo "                  Writes nothing; used by scripts/check-conf-drift.sh."
            exit 0
            ;;
    esac
done

# -----------------------------------------------------------------------------
# confirm MSG — prompts the user with MSG [Y/n] and returns 0 (yes) or 1 (no).
# Default answer is yes, so pressing Enter without typing accepts.
#
# SECURITY (2026-10-01, t_f4202b79): this function used to answer "yes" on EMPTY
# input. Non-interactively (stdin closed / not a TTY — CI, an agent, an SSH
# one-liner, `init.sh < /dev/null`) `read` returns immediately with resp="",
# which fell through to the `*)` arm and returned 0 — so the wipe below ran
# with nobody there to answer it. On CT106 `dev` that destroyed the live 16 GB
# data-lab EDW: postgres came up against an empty PGDATA, ran initdb +
# postgres/init/01_databases.sql, and every database came back empty.
#
# The prompt is a suggestion; it must never be the only thing standing between
# a `rm -rf` of the warehouse and a script with no human attached. So: when
# there is no TTY to ask, say so and take the SAFE branch. Callers that pass
# --wipe are making the decision explicitly and are unaffected.
# -----------------------------------------------------------------------------
confirm() {
    local msg=$1

    # No interactive terminal: we cannot get consent, so we must not imply it.
    if [ ! -t 0 ]; then
        echo "" >&2
        echo "  REFUSING: $msg" >&2
        echo "  stdin is not a TTY, so this cannot ask you anything." >&2
        echo "  Treating a non-interactive run as NO. Existing _conf/ is KEPT." >&2
        echo "  (To wipe deliberately, re-run with --wipe, or answer at a real prompt.)" >&2
        echo "" >&2
        return 1
    fi

    read -r -p "$msg [Y/n] " resp
    case "$resp" in
        [nN]*) return 1 ;;
        *) return 0 ;;
    esac
}

# -----------------------------------------------------------------------------
# Check for existing _conf/ directories
# -----------------------------------------------------------------------------
# Build a list of any _conf/ subdirectories that already exist.  If the list
# is non-empty it means a previous deploy has left data behind; the user is
# prompted to choose between a clean wipe or an in-place re-seed.
EXISTING_DIRS=()
for d in airflow postgres superset cloudbeaver homepage dockhand marmot; do
    [ -d "$CONF/$d" ] && EXISTING_DIRS+=("$CONF/$d")
done

# WIPED=1 when this run actually discarded the old _conf/ (explicit --wipe, or an
# interactive "yes"). Read by the fresh-secret step below.
WIPED=0

# --seed-only and --seed-manifest are NOT init: a re-seed is the opposite of a
# wipe, and it must be safe to run on a live slot whose _conf/ holds the EDW. So
# neither mode even looks at this question — and `--seed-only --wipe` cannot
# delete anything, because this guard is what gates the wipe, not the flag alone
# (t_c469e624; a flag that only works in the intended combination is a trap).
if [ ${#EXISTING_DIRS[@]} -gt 0 ] && [ "$SEED_ONLY" -eq 0 ] && [ "$SEED_MANIFEST" -eq 0 ]; then
    echo ""
    echo "=== Existing _conf/ directories detected ==="
    for d in "${EXISTING_DIRS[@]}"; do echo "  $d"; done
    echo ""
    if [ "$WIPE_CONF" -eq 1 ]; then
        # Explicit opt-in (--wipe): the caller has made the decision.
        echo "  --wipe given: removing _conf/ directories..."
        for d in "${EXISTING_DIRS[@]}"; do
            rm -rf "$d"
            echo "  Removed: $d"
        done
        WIPED=1
    elif confirm "Delete all existing _conf/ directories and do a clean init?"; then
        # Wipe selected: remove all listed dirs so the stack starts completely fresh.
        echo "  Removing _conf/ directories..."
        for d in "${EXISTING_DIRS[@]}"; do
            rm -rf "$d"
            echo "  Removed: $d"
        done
        WIPED=1
    else
        # Keep selected: seed files will still be overwritten below, but
        # database files, logs, and other runtime data are preserved.
        echo "  Keeping existing _conf/. Seeded files will be overwritten; runtime data (DBs, logs) preserved."
    fi
    echo ""
fi

# -----------------------------------------------------------------------------
# Container uid resolution + ownership helper (audit C5, ae26403)
#
# Three runtime directories below are mounted into containers that deliberately
# run as a NON-ROOT uid, so they must be writable by that uid -- but they are
# NOT world writable. They used to be `chmod 777`, which granted write access to
# every user on the host: Airflow task logs, the Superset package-install
# scratch dir, and the MinIO object store (executive report exports). Narrowed
# 2026-10-01; scripts/assert-no-world-writable.sh fails the build if a 777
# returns.
# -----------------------------------------------------------------------------

# env_value KEY FILE... — print the first non-empty value of KEY, searching the
# given files in order. Strips inline comments and surrounding quotes/whitespace.
env_value() {
    local key=$1; shift
    local f line
    for f in "$@"; do
        [ -f "$f" ] || continue
        line=$(sed -n "s/^[[:space:]]*${key}=//p" "$f" | head -1)
        line=${line%%#*}                        # both files carry inline comments
        line=$(printf '%s' "$line" | tr -d "\"' \r\n")
        [ -n "$line" ] && { printf '%s' "$line"; return 0; }
    done
    return 0
}

# Mirror compose.yaml's interpolation chain: ${AIRFLOW_UID:-${PUID:-50000}}.
# Resolve against the SAME files compose reads, so the uid init.sh chowns to is
# the uid the container actually runs as -- a mismatch here is exactly the
# failure mode this change has to avoid (a too-narrow dir silently breaking the
# service).
AIRFLOW_RUNTIME_UID=${AIRFLOW_UID:-$(env_value AIRFLOW_UID "$STACKS/airflow/.env" "$STACKS/global.env")}
AIRFLOW_RUNTIME_UID=${AIRFLOW_RUNTIME_UID:-${PUID:-$(env_value PUID "$STACKS/airflow/.env" "$STACKS/global.env")}}
case ${AIRFLOW_RUNTIME_UID:-} in
    ''|*[!0-9]*) AIRFLOW_RUNTIME_UID=50000 ;;
esac
# The manifest is machine-readable, so this diagnostic (stdout, like the rest of
# init.sh's progress log) is suppressed in that mode — a caller parsing pairs must
# not have to know to skip a header line (t_c469e624).
[ "$SEED_MANIFEST" -eq 1 ] ||
    echo "  airflow runtime uid = ${AIRFLOW_RUNTIME_UID} (compose: \${AIRFLOW_UID:-\${PUID:-50000}}:0)"

# apache/superset:4.1.2 bakes USER superset (uid 1000) into the image, and all
# three superset services inherit it -- none of them sets `user:` in compose.
# Verify after any image bump with: docker inspect superset --format '{{.Config.User}}'
SUPERSET_UID=1000

# objectstore/compose.yaml declares no `user:`, so the container runs as the
# image's own `rustfs` user (uid/gid 10001) and is the only thing that mounts
# _conf/objectstore. The S3 export writes through the boto3 API, never the
# filesystem, so nothing else needs access. RustFS writes its `.rustfs.sys` metadata
# tree into the data dir at start, so a root-owned 0755 dir (what the MinIO image,
# uid 0, was given) is not enough — it has to be owned by 10001.
OBJECTSTORE_UID=10001

# set_owner PATH UID:GID -- chown a directory tree, best effort. init.sh normally
# runs as root; when it does not we say so loudly instead of dying under `set -e`
# or silently leaving a mode that the non-root container user cannot write to.
set_owner() {
    local target=$1 owner=$2
    if chown -R "$owner" "$target" 2>/dev/null; then
        return 0
    fi
    echo "  WARNING: could not chown '$target' to $owner (needs root)." >&2
    echo "           Re-run init.sh as root -- a non-root container user that" >&2
    echo "           mounts it will fail to write at start-up." >&2
}

# -----------------------------------------------------------------------------
# The seeded set — ONE definition, read by both the copy and the report
#
# The running stack does not read this tree. init.sh copies a handful of files
# into _conf/, and the containers mount _conf/: superset executes
# _conf/superset/superset_config.py, cloudbeaver reads its workspace file,
# homepage reads _conf/homepage/*.yaml. So a change committed to the repo can be
# on the slot, look applied, and still be invisible to the process that consumes
# it — 2026-10-25: a rate-limiter fix sat in superset/superset_config.py while the
# container kept serving 429s from the old copy, and two --force-recreate changed
# nothing because the file they re-read was the stale one (kanban t_c469e624).
#
# A compose-file change is obviously inert (nothing restarted it). A change to a
# bind-mounted file looks applied, because the file IS on the slot. That
# asymmetry is why this list is defined once and read twice: seed_conf copies it,
# and `init.sh --seed-manifest` prints it for scripts/check-conf-drift.sh to
# compare against _conf/. A second, hand-kept list would drift from this one —
# the same defect one level up.
#
# Format: <source relative to the repo root; a glob is expanded>|<destination
# relative to _conf/>[|<kind>]. A destination ending in / keeps the file's own
# name. `kind` is empty for a byte-for-byte copy, and `render` for a file whose
# content is derived per host at seed time (see render_cloudbeaver_datasources);
# the manifest carries it so check-conf-drift.sh can compare the right thing —
# a rendered file is never byte-identical to its source, by design.
# -----------------------------------------------------------------------------
seed_pairs() {
    cat <<'SEED_PAIRS'
superset/superset_config.py|superset/superset_config.py
superset/setup.py|superset/setup.py
superset/_superset_query_context.py|superset/_superset_query_context.py
superset/_superset_chart_params.py|superset/_superset_chart_params.py
superset/_superset_dataset_metadata.py|superset/_superset_dataset_metadata.py
superset/_superset_freshness_clock.py|superset/_superset_freshness_clock.py
superset/_superset_lookup.py|superset/_superset_lookup.py
superset/_superset_seed_lock.py|superset/_superset_seed_lock.py
superset/_superset_reconcile.py|superset/_superset_reconcile.py
superset/_superset_registry.py|superset/_superset_registry.py
superset/create_missing_dashboards.py|superset/create_missing_dashboards.py
superset/create_grocery_ops_dashboard.py|superset/create_grocery_ops_dashboard.py
superset/create_data_quality_dashboard.py|superset/create_data_quality_dashboard.py
superset/create_support_ops_dashboard.py|superset/create_support_ops_dashboard.py
superset/create_pipeline_health_dashboard.py|superset/create_pipeline_health_dashboard.py
superset/verify_registry_coverage.py|superset/verify_registry_coverage.py
reporting/registry.yml|reporting/registry.yml
cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json|cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json|render
homepage/config/*|homepage/
SEED_PAIRS
}

# seed_manifest — print the seeded set with globs expanded, one
# "source<TAB>destination[<TAB>kind]" per line, relative to the repo root and to
# _conf/. READ-ONLY: it copies nothing and creates nothing.
#
# A source that is missing is reported on stderr and left out of the manifest —
# the caller compares the pairs it was given, and a file that does not exist in
# this tree cannot have been seeded from it.
seed_manifest() {
    local src dest kind f out_dest
    while IFS='|' read -r src dest kind; do
        [ -n "$src" ] || continue
        for f in "$STACKS"/$src; do
            if [ ! -e "$f" ]; then
                echo "  note: $src is not in this tree, so it is not in the manifest" >&2
                continue
            fi
            case "$dest" in
                */) out_dest="$dest$(basename "$f")" ;;
                *)  out_dest="$dest" ;;
            esac
            if [ -n "$kind" ]; then
                printf '%s\t%s\t%s\n' "${f#"$STACKS"/}" "$out_dest" "$kind"
            else
                printf '%s\t%s\n' "${f#"$STACKS"/}" "$out_dest"
            fi
        done
    done <<< "$(seed_pairs)"
}

# seed_service_header SERVICE — the echo init.sh has always printed per service,
# kept verbatim so an existing log grep still reads the same.
seed_service_header() {
    case "$1" in
        superset)    echo "=== Seeding superset ===" ;;
        cloudbeaver) echo "=== Seeding cloudbeaver workspace ===" ;;
        homepage)    echo "=== Seeding homepage config ===" ;;
        *)           echo "=== Seeding $1 ===" ;;
    esac
}

# render_cloudbeaver_datasources SRC DEST — seed CloudBeaver's connections with
# THIS host's database credentials instead of copying them out of git.
#
# The seed used to commit "password": "postgres" for the EDW and the Airflow
# metadata DB and "verisim" for the source, with save-password true, and the
# seed step copied it verbatim — so the EDW superuser credential lived in a
# git-tracked file AND in a world-readable file under _conf/ on every host, and
# rotating POSTGRES_PASSWORD (audit C1) touched neither copy. That is audit M4
# (t_deea3f25). install.sh now rotates POSTGRES_PASSWORD on a fresh install
# (t_5377b572), so a copy of the old literal would ALSO stop authenticating the
# moment the superuser role is bootstrapped with the generated value — this
# render step is what keeps the console working across that rotation.
#
# Rendered rather than simply left out: CloudBeaver only populates its encrypted
# credentials-config.json after a human opens a connection once, so a seed with
# no password would prompt on first login and lose the "connections appear on
# first login" property cloudbeaver/README.md documents. save-password is false
# in the rendered copy, so CloudBeaver does not mirror the credential back into
# this file after that first connect.
#
# Mode 0600: the cloudbeaver container runs as root (its compose.yaml declares no
# `user:`), so root is the only uid that reads it, and no group on this stack
# needs it. The file lives in _conf/, which is not tracked.
#
# CloudBeaver's own mechanism — a secret provider (AWS Secrets Manager, HashiCorp
# Vault, CyberArk) — was checked and rejected: every supported provider needs an
# external vault server and this estate has none, so a secret reference here
# would be correct in the file and broken at runtime.
render_cloudbeaver_datasources() {
    local src=$1 dest=$2
    local pg_user="" pg_pw="" verisim_user="" verisim_pw="" rc

    # Read all four values out of global.env rather than trusting the caller's
    # environment: init.sh runs from a shell where they are usually unset, and
    # shipping an empty password would look identical to success right up until
    # someone tried to connect.
    #
    # The two verisim values joined them in t_8bfb10c8: the source password is
    # generated per host now, so a hardcoded `verisim` in this renderer would
    # seed every CloudBeaver connection with a credential the database has not
    # accepted since the install.
    #
    # Parsed in python, not `sed | tr`. The obvious shell form is wrong in a way
    # that is silent and reads like a renderer bug: `tr -d '[:space:]'` DELETES
    # THE CHARACTERS in the set, not whitespace runs, so it eats every s, c, r,
    # e, t, p, a, w, space and tab in the password ("s3cret-real-pw" -> "p").
    # Trailing whitespace and an inline comment are trimmed and nothing else, so
    # a password containing a space, colon, quote or backslash survives intact.
    if [ -f "$STACKS/global.env" ]; then
        { IFS=$'\t' read -r pg_user pg_pw verisim_user verisim_pw; } < <(STACKS="$STACKS" python3 <<'PY'
import os, re
path = os.path.join(os.environ["STACKS"], "global.env")
vals = {"POSTGRES_USER": "", "POSTGRES_PASSWORD": "",
        "VERISIM_POSTGRES_USER": "", "VERISIM_POSTGRES_PASSWORD": ""}
try:
    for line in open(path, errors="replace"):
        m = re.match(r"^(POSTGRES_USER|POSTGRES_PASSWORD|VERISIM_POSTGRES_USER|VERISIM_POSTGRES_PASSWORD)=(.*)$", line.rstrip("\n"))
        if m and not vals[m.group(1)]:
            vals[m.group(1)] = m.group(2).split("#")[0].strip()
except OSError:
    pass
print("%s\t%s\t%s\t%s" % (vals["POSTGRES_USER"], vals["POSTGRES_PASSWORD"],
                          vals["VERISIM_POSTGRES_USER"], vals["VERISIM_POSTGRES_PASSWORD"]))
PY
        )
    fi
    # PRECEDENCE: global.env is the source of truth; the ambient environment only
    # wins when the file holds nothing usable. Taking the environment
    # unconditionally is how this renderer first "failed" in testing — a leftover
    # POSTGRES_PASSWORD=p in the operator's own shell overrode the file and every
    # rendered credential came out as "p".
    case "$pg_pw" in
        ""|GENERATE_ME_SECRET|YOUR_*)
            if [ -n "${POSTGRES_USER:-}" ] && [ -n "${POSTGRES_PASSWORD:-}" ] \
               && [ "${POSTGRES_PASSWORD}" != "GENERATE_ME_SECRET" ]; then
                pg_user="$POSTGRES_USER"
                pg_pw="$POSTGRES_PASSWORD"
                echo "  (global.env has no usable POSTGRES_PASSWORD — using the environment)"
            fi
            ;;
    esac
    [ -n "$pg_user" ] || pg_user="postgres"

    # The verisim source credential (t_8bfb10c8). global.env is the declaration;
    # the ambient environment only wins when the file has nothing usable — the
    # precedence the EDW pair above already uses. A slot that predates this key
    # has no VERISIM_POSTGRES_* line in global.env at all and its source DB still
    # holds `verisim`, which is why that literal survives as the last resort: it
    # is the live value there, not a new default. Where global.env carries the
    # generated password (every fresh install, every deployed slot), that wins.
    verisim_user="${VERISIM_DB_USER:-${verisim_user:-verisim}}"
    verisim_pw="${VERISIM_DB_PASSWORD:-${verisim_pw:-verisim}}"
    case "$verisim_pw" in
        ""|GENERATE_ME_*|YOUR_*)
            echo "  WARNING: VERISIM_POSTGRES_PASSWORD is unset or still a placeholder." >&2
            echo "  The source connection will be seeded with an unusable password;" >&2
            echo "  run bash generate-secrets.sh (or install.sh) and re-run this step." >&2
            ;;
    esac

    case "$pg_pw" in
        ""|GENERATE_ME_SECRET|YOUR_*)
            echo "  WARNING: POSTGRES_PASSWORD is unset or still a placeholder." >&2
            echo "  Seeding connections WITHOUT the EDW password — CloudBeaver will" >&2
            echo "  prompt for it on first use. Run 'bash generate-secrets.sh' (or" >&2
            echo "  install.sh) and re-run this script for a working console." >&2
            cp "$src" "$dest"
            chmod 600 "$dest"
            return 0
            ;;
        postgres|admin|adminadmin)
            echo "  WARNING: POSTGRES_PASSWORD is still a value this tree publishes." >&2
            echo "           The console will work against a Postgres bootstrapped with" >&2
            echo "           it, but the EDW is on a published credential: run install.sh" >&2
            echo "           or 'bash generate-secrets.sh', then re-run this script." >&2
            ;;
    esac

    # Insert the credentials with python: a password can contain characters sed
    # would treat as a delimiter, and JSON escaping is not something to hand-roll
    # in a shell. Written to a temp file then renamed, because a half-written
    # credentials file in the workspace is worse than none.
    SEED="$src" DEST="$dest" PG_USER="$pg_user" PG_PW="$pg_pw" \
    VERISIM_USER="$verisim_user" VERISIM_PW="$verisim_pw" \
    python3 <<'PY'
import json, os, sys

seed, dest = os.environ["SEED"], os.environ["DEST"]
with open(seed) as fh:
    doc = json.load(fh)

creds = {
    "postgres-jdbc-grocery-edw": (os.environ["PG_USER"], os.environ["PG_PW"]),
    "postgres-jdbc-airflow-meta": (os.environ["PG_USER"], os.environ["PG_PW"]),
    "postgres-jdbc-grocery-source": (os.environ["VERISIM_USER"], os.environ["VERISIM_PW"]),
}
missing = set(doc.get("connections", {})) - set(creds)
if missing:
    sys.exit("no credential mapping for connection(s): %s" % ", ".join(sorted(missing)))

for cid, conn in doc["connections"].items():
    user, pw = creds[cid]
    conf = conn.setdefault("configuration", {})
    auth = conf.setdefault("auth-properties", {})
    auth["user"] = user
    auth["password"] = pw
    # false: CloudBeaver keeps the credential only in its encrypted
    # credentials-config.json after a human connects once, rather than
    # mirroring it back into this file.
    conn["save-password"] = False
    conf.pop("_datalab-seed-note", None)
    conn.pop("_datalab-seed-note", None)

tmp = dest + ".tmp"
with open(tmp, "w") as fh:
    json.dump(doc, fh, indent="\t")
    fh.write("\n")
os.chmod(tmp, 0o600)
os.replace(tmp, dest)
PY
    rc=$?
    if [ "$rc" != 0 ]; then
        echo "  ERROR: could not render CloudBeaver credentials (exit $rc)." >&2
        echo "  Leaving the unseeded connections in place — the console will ask" >&2
        echo "  for the password, which is correct but not convenient." >&2
        cp "$src" "$dest"
        chmod 600 "$dest"
        return 0
    fi
    chmod 600 "$dest"
    echo "  Seeded 3 connections with this host's credentials (mode 600)."
}

# seed_conf — copy the seeded set from this tree into _conf/. THAT IS ALL: no
# wipe, no prompt, no runtime directories, no dbt mode repair, no TLS, no
# restart. Run on a live slot it only overwrites files whose content is derived
# from the tree; databases, logs and every unseeded path are untouched.
#
# This is the body `init.sh --seed-only` runs, and it is also the seed step of a
# normal init — one implementation, so the repair path cannot do something the
# real one does not.
seed_conf() {
    local src dest kind svc last="" seedlock

    # pip-extra: writable by the non-root superset container user (uid 1000) so
    # it can install psycopg2-binary here at init time; PYTHONPATH in
    # compose.yaml points here so both superset-init and the main superset
    # container find the package. Owned by that uid, not world writable (C5).
    mkdir -p "$CONF/superset/pip-extra"
    set_owner "$CONF/superset/pip-extra" "${SUPERSET_UID}:${SUPERSET_UID}"
    chmod 775 "$CONF/superset/pip-extra"

    # The seed mutex (superset/_superset_seed_lock.py, t_59b72ef4). The seed
    # scripts flock this file and they run as the container's uid 1000, while
    # _conf/superset itself is root-owned 0755 — so the FILE has to be created
    # here, owned by that uid, or the seed cannot open it and runs unlocked (it
    # falls back to pip-extra/ and says so). Contents are irrelevant: flock only
    # needs an open descriptor. Created once and left alone afterwards, so a
    # seed's own lock never shows up as conf drift.
    seedlock="$CONF/superset/.superset-seed.lock"
    [ -f "$seedlock" ] || : > "$seedlock"
    chown "${SUPERSET_UID}:${SUPERSET_UID}" "$seedlock" 2>/dev/null || true
    chmod 664 "$seedlock"
    # objectstore: S3 object storage (RustFS) for the data-lab#35 report export.
    # The image runs as uid/gid 10001 and writes `.rustfs.sys` into the data dir,
    # so it must own the directory; 750 rather than world-writable (C5).
    #
    # ADOPTING A MINIO DATA DIR (t_2c9dfdd8). A slot that ran the minio stack
    # keeps its objects in $CONF/minio. RustFS reads that layout directly, so the
    # first run on such a slot copies it — ONCE, into a temp dir that is renamed
    # into place, so an interrupted copy can never leave a half-populated
    # objectstore/ that RustFS would then serve as complete. The MinIO directory is
    # left untouched: it is the rollback path until the soak card passes.
    if [ ! -d "$CONF/objectstore" ] && [ -d "$CONF/minio" ]; then
        echo "  objectstore: adopting the existing $CONF/minio data dir (copy, original kept)"
        if rm -rf "$CONF/objectstore.tmp" 2>/dev/null \
           && mkdir -p "$CONF/objectstore.tmp" \
           && cp -a "$CONF/minio/." "$CONF/objectstore.tmp/" \
           && mv "$CONF/objectstore.tmp" "$CONF/objectstore"; then
            echo "  objectstore: copied $(du -sh "$CONF/objectstore" 2>/dev/null | cut -f1) of objects"
        else
            echo "  WARNING: could not copy $CONF/minio -> $CONF/objectstore." >&2
            echo "           RustFS will start on an EMPTY data dir; copy it by hand" >&2
            echo "           before starting the stack if those objects matter." >&2
            rm -rf "$CONF/objectstore.tmp" 2>/dev/null || true
        fi
    fi
    mkdir -p "$CONF/objectstore"
    set_owner "$CONF/objectstore" "${OBJECTSTORE_UID}:${OBJECTSTORE_UID}"
    chmod 750 "$CONF/objectstore"

    # reporting/ is a compose mount for the superset service (/app/reporting, so
    # the registry gate can read the contract; t_0f626849). Docker creates a
    # missing mount point ROOT-owned, and then the manifest cp below fails with
    # a bare permission error — name the cause instead.
    if ! mkdir -p "$CONF/reporting" 2>/dev/null || [ ! -w "$CONF/reporting" ]; then
        echo "ERROR: $CONF/reporting is not writable (root-owned? Docker created it" >&2
        echo "       for the compose mount before init.sh ran)." >&2
        exit 1
    fi

    while IFS=$'\t' read -r src dest kind; do
        [ -n "$src" ] || continue
        svc="${dest%%/*}"
        [ "$svc" = "$last" ] || { seed_service_header "$svc"; last="$svc"; }
        mkdir -p "$CONF/$(dirname "$dest")"
        if [ "$kind" = "render" ]; then
            render_cloudbeaver_datasources "$STACKS/$src" "$CONF/$dest"
        else
            cp "$STACKS/$src" "$CONF/$dest"
        fi
    done < <(seed_manifest)
}

# -----------------------------------------------------------------------------
# --seed-manifest and --seed-only stop here, before anything mutates
# -----------------------------------------------------------------------------
# Both are deliberately handled ABOVE the runtime-directory, dbt-mode and TLS
# sections: a re-seed that also rewrote file modes across the dbt tree, or issued
# a certificate, would be a different and much larger operation than the one the
# operator asked for. (The wipe question is already gated on these flags above.)
if [ "$SEED_MANIFEST" -eq 1 ]; then
    seed_manifest
    exit 0
fi

if [ "$SEED_ONLY" -eq 1 ]; then
    echo ""
    echo "=== Re-seeding _conf/ from this tree (no wipe, no restart) ==="
    seed_conf
    echo ""
    echo "=== Seed complete — _conf/ holds this tree's copies ==="
    echo "    A file the service reads at START-UP is still in the container's"
    echo "    memory as the old copy. Restart the service that reads it, e.g."
    echo "      docker compose -f superset/compose.yaml restart superset"
    exit 0
fi

# -----------------------------------------------------------------------------
# Mint a fresh per-host secret set on a fresh or wiped environment
# -----------------------------------------------------------------------------
# The environment lifecycle itself owns the secret bootstrap (t_96c6176d): a
# brand-new environment, and one whose _conf/ was just wiped by a reset, starts
# with per-env generated secrets for EVERY class — the at-rest keys, the shared
# session secret, the universal console password and its aliases, the EDW and
# object-store credentials and the Marmot keys — instead of the tracked
# template's shipped defaults or whatever the pre-reset environment held.
#
# The predicate is the one this script already computed: EXISTING_DIRS empty
# means a fresh environment; WIPED=1 means the reset discarded the old state.
# A run that KEEPS existing _conf/ never rotates anything — the databases and
# the ciphertext they hold are still there, so their keys must stay.
#
# generate-secrets.sh --rotate-all re-checks that precondition itself (stored
# state under _conf/ -> exit 3, nothing written) and refuses rather than
# orphan state. Running it HERE, before the runtime directories and seed_conf
# below, is what lets the CloudBeaver datasource seed render the NEW EDW and
# source passwords instead of the ones just rotated away.
#
# reset-slot.sh, app-layer.sh, full-cycle.sh and install.sh all reach this step
# through `init.sh` / `init.sh --wipe`; refresh-slot-tree.sh keeps _conf/ and so
# rightly does not rotate.
if [ "$SEED_ONLY" -eq 0 ] && [ "$SEED_MANIFEST" -eq 0 ]; then
    if [ "$WIPED" -eq 1 ] || [ ${#EXISTING_DIRS[@]} -eq 0 ]; then
        if [ "$WIPED" -eq 1 ]; then
            echo "=== Minting a fresh per-host secret set (reset) ==="
        else
            echo "=== Minting a fresh per-host secret set (fresh environment) ==="
        fi
        if [ -f "$STACKS/generate-secrets.sh" ] && [ -f "$STACKS/global.env" ]; then
            bash "$STACKS/generate-secrets.sh" --rotate-all
        else
            echo "  note: generate-secrets.sh or global.env is missing in $STACKS —"
            echo "        no per-host secret set was minted (a bare init.sh copy, not a clone)."
        fi
        echo ""
    fi
fi

# -----------------------------------------------------------------------------
# Create runtime directories
# -----------------------------------------------------------------------------
# These directories are mounted into containers as volumes.  They must exist
# on the host before `docker compose up` runs or Docker will create them as
# root-owned, which can cause permission errors inside some containers.
#
# The three containers below are all in group 0 (airflow explicitly via the
# `:0` in its user field), so group write is what grants access and "other" is
# given nothing. If you change a container's uid, change the matching variable
# above and re-verify with `docker inspect <c> --format '{{.Config.User}}'`.
echo "=== Creating runtime directories ==="
mkdir -p $CONF/airflow/{logs,config,plugins,data}   # Airflow worker logs, DAG plugins, and data
# airflow/logs -- the airflow services run as ${AIRFLOW_UID:-${PUID:-50000}}:0.
# chown -R also repairs trees left behind by an earlier uid: a 50000-owned log
# subtree is not writable by a container running as 1000, even at mode 777.
set_owner $CONF/airflow/logs "${AIRFLOW_RUNTIME_UID}:0"
chmod -R u+rwX,g+rwX,o-rwx $CONF/airflow/logs
mkdir -p $CONF/postgres/data                         # PostgreSQL data files (WAL, tables, indexes)
mkdir -p $CONF/superset/data                         # Superset cache and export scratch space
mkdir -p $CONF/dockhand                              # Dockhand app database (SQLite)
mkdir -p $CONF/marmot/pgdata                         # Marmot catalog Postgres data (own cluster)
chmod 700 $CONF/marmot $CONF/marmot/pgdata


# -----------------------------------------------------------------------------
# Restore dbt file modes from the git index (audit M3, t_2948bd3a).
#
# The airflow-init entrypoint removes world-write from the whole dbt tree, but
# it cannot restore each file's recorded mode: the git index lives at
# /opt/data-lab/.git and is NOT bind-mounted into any container, so `git ls-files`
# inside the init container matches nothing. Because the tree arrives with an
# exec bit on every file (from the old world-writable grant), files git stores
# as 100644 end up 100755 — and core.fileMode compares exactly that bit, so the
# deployed checkout reads as modified. Measured: 8 files on CT106.
#
# So do it here, on the HOST, where the index is. Only the executable bit is
# touched: the read/write bits are invisible to git and group-write must stay so
# the containers (which all run with gid 0) can write the tree.
# -----------------------------------------------------------------------------
echo "=== Restoring dbt file modes from the git index ==="
DBT_DIR="$STACKS/airflow/dbt"
DBT_REL="airflow/dbt"
if [ -d "$DBT_DIR" ] && git -C "$STACKS" rev-parse --git-dir >/dev/null 2>&1; then
    RESTORED=0
    # `git ls-files -s -- airflow/dbt` emits paths RELATIVE TO THE REPO ROOT, i.e.
    # already prefixed `airflow/dbt/`. Target them as "$STACKS/$REL", NOT as
    # "$DBT_DIR/$REL" — the latter doubles the prefix and every [ -e ] fails
    # silently, so the loop reports 0 restored and looks like it ran.
    #
    # Each mode is set from scratch rather than nudged: the tree arrives at 777,
    # so removing only the group/other WRITE bits would leave other-EXEC set and
    # the tree still world-readable-and-touchable. Owner stays as-is because the
    # container's chown owns it; group-write is preserved because every airflow
    # service and dbt-docs runs with gid 0 and must write this tree.
    while read -r MODE _ _ REL; do
        [ -n "$REL" ] || continue
        TARGET="$STACKS/$REL"
        [ -e "$TARGET" ] || continue
        case "$MODE" in
            # Set the FULL mode, owner included. A symbolic chmod only ADDS or
            # REMOVES the bits named: the file arrives with x already set from
            # the old grant, so `g+r,o-w` leaves it executable and a file git
            # records as 100644 stays 100755 — the one bit core.fileMode compares.
            # An explicit numeric mode is idempotent, which is what a re-run needs.
            #
            # Mode is the exec bit PLUS group-write. group-write must survive:
            # every airflow service and dbt-docs runs with gid 0, and the tree is
            # chowned to the container uid (1000 on CT106, 50000 on CT107), so
            # group is the ONLY common handle between them — without g+w a slot
            # breaks with PermissionError. Others get read-only, never write.
            # git cannot see any of this: core.fileMode compares the x bit alone.
            100755) chmod 0775 "$TARGET" 2>/dev/null && RESTORED=$((RESTORED+1)) ;;
            100644) chmod 0664 "$TARGET" 2>/dev/null && RESTORED=$((RESTORED+1)) ;;
        esac
    done < <(git -C "$STACKS" ls-files -s -- "$DBT_REL" 2>/dev/null)
    # Directories are not tracked, so the loop above cannot reach them, and the
    # old grant made them world-writable too. Give them the mode the container
    # block establishes: setgid, group rwx, no access for others. Group-write is
    # what lets the stack write; setgid keeps new files in group root.
    find "$DBT_DIR" -type d -exec chmod g+rwx,o-w {} + 2>/dev/null
    find "$DBT_DIR" -type d -exec chmod g+s {} + 2>/dev/null
    echo "  restored recorded mode on $RESTORED tracked file(s)"
    if [ "$RESTORED" -eq 0 ]; then
        echo "  WARNING: no dbt file matched — the tree and the index disagree."
        echo "           Check that this checkout has $DBT_REL/ tracked."
    fi
else
    echo "  skipped (no git index or no dbt tree at $DBT_DIR)"
fi

# -----------------------------------------------------------------------------
# Issue the Postgres TLS certificate (audit H8, t_2cecee9b)
# -----------------------------------------------------------------------------
# Before `postgres` will start with `ssl=on` it needs a server certificate, and
# every client in the stack is configured with `sslmode=verify-full`, which also
# needs the CA that signed it. Both are issued here so that the documented
# procedure — `bash init.sh && bash start.sh` — remains the whole procedure, with
# no manual TLS step a fresh clone could skip.
#
# The script is idempotent, so this runs on every init.sh without rotating the
# certificate on a host that already has a valid one (rotating it would break
# every running client until they were recreated).
echo "=== Issuing Postgres TLS certificate ==="
if bash "$STACKS/postgres/generate-tls-certs.sh"; then
    :
else
    # Do not abort the whole init: init.sh also seeds every other service, and
    # the useful message is the script's. Postgres will then fail to start with
    # a clear error naming the missing certificate, rather than silently coming
    # up without TLS.
    echo "WARNING: certificate generation failed — Postgres will not start until this succeeds."
    echo "         Re-run: bash $STACKS/postgres/generate-tls-certs.sh --force"
fi

# -----------------------------------------------------------------------------
# Seed config files into _conf/
# -----------------------------------------------------------------------------
# Several services need config files present before the container starts.
# These files live in the repo (stacks/) and are copied to _conf/ so that:
#   1. The repo copy can be updated and re-seeded without touching live data.
#   2. The running container has a stable, editable config it can write to.
#
# The set itself, and why it is defined once for both this step and the drift
# report, is seed_pairs() above.

seed_conf

# -----------------------------------------------------------------------------
# Done
# -----------------------------------------------------------------------------
echo ""
echo "=== Init complete ==="
echo ""
echo "Run ./start.sh to bring all stacks online."
echo "Run ./stop.sh  to bring all stacks offline."
echo "Run ./setup.sh after first start to adopt stacks in Dockhand."
echo ""
