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
for arg in "$@"; do
    case "$arg" in
        --wipe) WIPE_CONF=1 ;;
        -h|--help)
            sed -n '2,7p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            echo
            echo "Usage: init.sh [--wipe]"
            echo
            echo "  --wipe   delete existing _conf/ directories without prompting."
            echo "           Without it, a non-interactive run NEVER wipes (it keeps"
            echo "           existing data); an interactive run asks as before."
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
for d in airflow postgres superset cloudbeaver homepage dockhand; do
    [ -d "$CONF/$d" ] && EXISTING_DIRS+=("$CONF/$d")
done

if [ ${#EXISTING_DIRS[@]} -gt 0 ]; then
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
    elif confirm "Delete all existing _conf/ directories and do a clean init?"; then
        # Wipe selected: remove all listed dirs so the stack starts completely fresh.
        echo "  Removing _conf/ directories..."
        for d in "${EXISTING_DIRS[@]}"; do
            rm -rf "$d"
            echo "  Removed: $d"
        done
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
echo "  airflow runtime uid = ${AIRFLOW_RUNTIME_UID} (compose: \${AIRFLOW_UID:-\${PUID:-50000}}:0)"

# apache/superset:4.1.2 bakes USER superset (uid 1000) into the image, and all
# three superset services inherit it -- none of them sets `user:` in compose.
# Verify after any image bump with: docker inspect superset --format '{{.Config.User}}'
SUPERSET_UID=1000

# minio/compose.yaml declares no `user:`, so the minio container runs as root
# (uid 0) and is the only thing that mounts _conf/minio. The S3 export writes
# through the boto3 API, never the filesystem, so nothing else needs access.
MINIO_UID=0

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

echo "=== Seeding superset ==="
mkdir -p $CONF/superset
# pip-extra: writable by the non-root superset container user (uid 1000) so it
# can install psycopg2-binary here at init time; PYTHONPATH in compose.yaml
# points here so both superset-init and the main superset container find the
# package. Owned by that uid, not world writable (audit C5).
mkdir -p $CONF/superset/pip-extra
set_owner $CONF/superset/pip-extra "${SUPERSET_UID}:${SUPERSET_UID}"
chmod 775 $CONF/superset/pip-extra
# minio: S3 object storage for the data-lab#35 report export. minio/compose.yaml
# declares no `user:`, so the container runs as root (uid 0) and is the only
# writer. Owned by that uid, not world writable (audit C5).
mkdir -p $CONF/minio
set_owner $CONF/minio "${MINIO_UID}:${MINIO_UID}"
chmod 750 $CONF/minio
# superset_config.py — main Superset configuration (DB URI, secret key, feature flags).
cp $STACKS/superset/superset_config.py $CONF/superset/superset_config.py
# setup.py — Python script run by the superset-setup container on first boot
# to auto-provision the EDW database connection and import dashboards.
cp $STACKS/superset/setup.py $CONF/superset/setup.py
cp $STACKS/superset/_superset_query_context.py $CONF/superset/_superset_query_context.py
# _superset_chart_params.py — the singular-metric rule for pie / big_number
# charts, shared by the grocery-ops seed and the offline bundle repair. Without
# it a seeded/imported pie chart renders "Unexpected error" forever.
cp $STACKS/superset/_superset_chart_params.py $CONF/superset/_superset_chart_params.py
# _superset_dataset_metadata.py — shared dataset-column refresh used by every seed
# script (a dataset's column list is a snapshot; the marts are rebuilt by dbt).
cp $STACKS/superset/_superset_dataset_metadata.py $CONF/superset/_superset_dataset_metadata.py
cp $STACKS/superset/create_missing_dashboards.py $CONF/superset/create_missing_dashboards.py
cp $STACKS/superset/create_grocery_ops_dashboard.py $CONF/superset/create_grocery_ops_dashboard.py
cp $STACKS/superset/create_data_quality_dashboard.py $CONF/superset/create_data_quality_dashboard.py

echo "=== Seeding cloudbeaver workspace ==="
mkdir -p $CONF/cloudbeaver/workspace/GlobalConfiguration/.dbeaver
# data-sources.json — pre-configures the EDW and Verisim database connections
# in CloudBeaver so they appear automatically on first login.
cp $STACKS/cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json \
   $CONF/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json

echo "=== Seeding homepage config ==="
mkdir -p $CONF/homepage
# Homepage (gethomepage.dev) reads YAML config files for its service tiles.
# The repo contains pre-configured tiles for every stack service.
cp $STACKS/homepage/config/* $CONF/homepage/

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
