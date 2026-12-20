#!/bin/bash
# =============================================================================
# Stop all stacks (reverse start order).
# _conf/ data is preserved — run init.sh to wipe and reinitialize.
# =============================================================================

# Resolve the repo root from this script's own location.
STACKS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# stop NAME — runs `docker compose down` for the named stack.
#
# `docker compose down` stops and removes containers and networks but leaves
# named volumes and bind-mount data (in _conf/) intact.  All persistent data
# (databases, logs, dashboards) survives a stop/start cycle.
stop() {
    local name=$1
    local dir=$STACKS/$name
    echo ""
    echo "--- $name ---"
    docker compose -f $dir/compose.yaml down
}

echo "=== Stopping all stacks ==="

# Retired stacks — containers the tree no longer names (t_2c9dfdd8, 261209).
#
# `docker compose down` can only name a stack whose compose file is in the tree,
# and the minio stack's file left it when objectstore/ replaced it. A slot that has
# not been through the swap still has `minio` + `minio-init` running and BOUND to
# host ports 9000/9001, so leaving them would make the next `start.sh` fail on the
# bind and read as a platform fault instead of an upgrade step. Removing the
# containers is enough for a rollback: the old compose file is in git (and in the
# operator's rollback copy) and recreates both from the same image and data dir.
retire_legacy_containers() {
    local c
    for c in minio minio-init; do
        docker inspect "$c" >/dev/null 2>&1 || continue
        echo "  removing retired container: $c (replaced by objectstore/objectstore-init)"
        docker rm -f "$c" >/dev/null
    done
}

retire_legacy_containers

stop marmot           # Data catalog — started last (after objectstore); stop first
stop objectstore      # S3 storage (RustFS) — standalone

# Stacks are stopped in reverse start order so that dependents are torn down
# before the services they depend on.  Stopping postgres before Airflow, for
# example, would cause Airflow to log connection errors during shutdown.

stop dbt-docs         # Data catalog — no other stack depends on it
stop homepage         # Landing page — no dependencies
stop cloudbeaver      # Database GUI — no dependencies
stop superset         # BI layer — depends on postgres (stopped later)
stop airflow          # Orchestrator — depends on postgres (stopped later)
stop verisim-support  # Contact-centre source — started before airflow, so stopped after it
stop verisim-grocery  # Data source — independent, but stopped before postgres for clean ordering
stop postgres         # Shared EDW — stopped last; all dependent stacks are already down
stop dockhand         # Management UI — stopped last so it can observe the shutdown sequence

echo ""
echo "=== All stacks stopped ==="
echo ""
echo "_conf/ data is preserved. Run ./start.sh to bring stacks back online."
echo "Run ./init.sh to wipe _conf/ and do a clean reinitialize."
echo ""
