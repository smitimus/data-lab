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
# Create runtime directories
# -----------------------------------------------------------------------------
# These directories are mounted into containers as volumes.  They must exist
# on the host before `docker compose up` runs or Docker will create them as
# root-owned, which can cause permission errors inside some containers.
echo "=== Creating runtime directories ==="
mkdir -p $CONF/airflow/{logs,config,plugins,data}   # Airflow worker logs, DAG plugins, and data
chmod 777 $CONF/airflow/logs                        # airflow runs as UID 50000; needs to create log subdirs
mkdir -p $CONF/postgres/data                         # PostgreSQL data files (WAL, tables, indexes)
mkdir -p $CONF/superset/data                         # Superset cache and export scratch space
mkdir -p $CONF/dockhand                              # Dockhand app database (SQLite)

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
# pip-extra: world-writable dir so the non-root superset container user can install
# psycopg2-binary here at init time; PYTHONPATH in compose.yaml points here so
# both superset-init and the main superset container find the package.
mkdir -p $CONF/superset/pip-extra && chmod 777 $CONF/superset/pip-extra
# minio: world-writable data dir for S3 object storage (data-lab#35 report export).
mkdir -p $CONF/minio && chmod 777 $CONF/minio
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
