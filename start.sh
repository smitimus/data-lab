#!/bin/bash
# =============================================================================
# Start all stacks in dependency order.
# Run init.sh first on a fresh machine to seed _conf/.
#
# Usage:
#   bash start.sh [--continue-on-error] [--help]
#
#   --continue-on-error  Log failures and continue to remaining stacks.
#                        Exits 1 at end if any stack failed.
#   --help / -h          Print this usage text.
# =============================================================================

# ---- Flag parsing -----------------------------------------------------------
CONTINUE_ON_ERROR=false
for arg in "$@"; do
    case "$arg" in
        --continue-on-error) CONTINUE_ON_ERROR=true ;;
        --help|-h)
            head -11 "$0" | tail -8 | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "Unknown flag: $arg" >&2
            echo "Usage: bash start.sh [--continue-on-error] [--help]" >&2
            exit 2
            ;;
    esac
done

# Resolve the repo root from this script's own location.
# This ensures the script works whether the repo is at /opt/stacks,
# /opt/data-lab, or any other path.
STACKS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Track failures so we can report at the end.
FAILURES=0

# fail_stack NAME RC — apply the failure policy for one stack.
#
# Shared by start_or_fail and the readiness gates so a gate that times out is
# reported the same way a stack that would not start is: exits immediately
# unless --continue-on-error is set, in which case it counts a failure and lets
# the remaining stacks come up. Before this existed, a timed-out gate returned
# 1 into an unguarded call site and the script sailed on to start Airflow
# against a database that did not exist — reporting success for a broken boot.
fail_stack() {
    local name=$1 rc=$2
    if $CONTINUE_ON_ERROR; then
        echo "WARNING: $name failed (exit $rc) — continuing" >&2
        FAILURES=$((FAILURES + 1))
        return 0
    fi
    exit "$rc"
}

# start_or_fail NAME [build] — brings up a single Docker Compose stack.
#
# If "build" is passed as the second argument, the local image is rebuilt
# before starting.  This is used for stacks (like Airflow) that have a
# custom Dockerfile rather than pulling a pre-built image.
#
# `docker compose up -d` starts containers in detached mode so the terminal
# is not blocked waiting for container output.
#
# Exits immediately on failure unless --continue-on-error is set, in which
# case it logs a warning, increments the failure counter, and returns.
#
# THE REGISTRY SENTINEL IS NAMED HERE, BEFORE THE PULL (t_4188a74d)
#
# minio/compose.yaml writes its image refs as
# `${MINIO_REGISTRY:-registry.invalid}/admin/{minio,mc}@sha256:…`. `registry.invalid`
# is an RFC 2606 name that can never resolve, and global.env ships exactly that
# value on purpose (the public mirror must not name the estate's registry) — so a
# slot whose global.env was never given the real host renders the sentinel, and
# `docker pull` used to fail with
#     failed to resolve reference "registry.invalid/admin/minio@sha256:…"
# which names neither the variable nor the file, and made a *configuration gap*
# read as an image problem (measured on CT107, then CT106, t_4188a74d). The
# images are not missing: the HOST is unset. Say so here, before the pull, and
# never let a sentinel stack be reported as merely "failed to start".
sentinel_refs() { # DIR — the rendered image refs whose registry host is reserved
    docker compose -f "$1/compose.yaml" config --images 2>/dev/null \
        | grep -E '(^|/)registry\.invalid/' || true
}

start_or_fail() {
    local name=$1
    local build=${2:-}
    local dir="$STACKS/$name"
    echo ""
    echo "--- $name ---"
    if [ "$build" = "build" ]; then
        docker compose -f "$dir/compose.yaml" build --quiet
    else
        # Pull images via `docker pull` (not `docker compose pull`) — compose pull
        # deadlocks silently on fresh machines, while docker pull is reliable.
        local refs sentinel
        refs="$(docker compose -f "$dir/compose.yaml" config --images 2>/dev/null)"
        sentinel="$(sentinel_refs "$dir")"
        if [ -n "$sentinel" ]; then
            echo "ERROR: $name renders the reserved sentinel registry host 'registry.invalid':" >&2
            printf '%s\n' "$sentinel" | sed 's/^/         /' >&2
            echo "       The images are not missing — the registry HOST is unset on this slot." >&2
            echo "       global.env ships 'MINIO_REGISTRY=registry.invalid' as a committed" >&2
            echo "       sentinel (it must not name the estate's registry in the public mirror)," >&2
            echo "       so a slot has to replace it once. Nothing will be pulled or started" >&2
            echo "       for $name until it does." >&2
            echo "       Set it, sync it, then re-run start.sh:" >&2
            echo "           sed -i 's|^MINIO_REGISTRY=.*|MINIO_REGISTRY=<registry-host>|' $STACKS/global.env" >&2
            echo "           python3 $STACKS/global-env-sync.py     # into $name/.env" >&2
            echo "       install.sh asks for the host as INTERNAL_REGISTRY; the deploy path" >&2
            echo "       (infra/scripts/app-layer.sh) sets it for a slot it provisions." >&2
            echo "       See minio/README.md, 'MINIO_REGISTRY — the one thing a fresh slot must set'." >&2
            fail_stack "$name (registry sentinel)" 1
            return 0
        fi
        printf '%s\n' "$refs" | xargs -r -n1 docker pull
    fi
    if docker compose -f "$dir/compose.yaml" up -d; then
        return 0
    fi
    local rc=$?
    fail_stack "$name" "$rc"
}

echo "=== Starting all stacks ==="

# wait_for_postgres — block until postgres is ready for the stacks that follow.
#
# Readiness is asserted in two stages, because they answer different questions
# and only the second is what the dependent stacks need:
#
#   1. TCP accept  — the post-init server is up and listening. This rules out
#      the entrypoint's socket-only temp server (see the note at step 3).
#   2. the databases exist — the real precondition. Verified by querying, not
#      by guessing a duration: postgres/init/01_databases.sql creates airflow,
#      superset and grocery, and Airflow/Superset/dbt-docs all fail at start if
#      their database is missing.
#
# A fresh initdb is the slow case (it is what the old `sleep 30` was tuned
# for), so the ceiling is generous; on an existing volume postgres is ready in
# about a second. The gate returns as soon as the answer is true, which is the
# point — the common path no longer pays for the worst case.
#
# Bounded, never unbounded: exceeding the ceiling FAILS the stack rather than
# proceeding to start Airflow against a database that is not there. Failing
# loudly at the gate is the only way the "postgres did not come up" case is
# ever distinguishable from "Airflow crashed later for some other reason".
wait_for_postgres() {
    local deadline=$(( $(date +%s) + ${POSTGRES_READY_TIMEOUT_S:-300} ))
    local want="airflow superset grocery" db n waited=0
    while [ "$(date +%s)" -lt "$deadline" ]; do
        # Stage 1: TCP, not the socket (see the comment at step 3).
        if docker exec postgres pg_isready -h 127.0.0.1 -p 5432 -U "${POSTGRES_USER:-postgres}" -q 2>/dev/null; then
            # Stage 2: the databases the dependent stacks connect to. `n` is the
            # all-present marker: it is left at 1 only if every db was found.
            n=1
            for db in $want; do
                if [ "$(docker exec postgres psql -U "${POSTGRES_USER:-postgres}" -d postgres -tAc \
                        "select count(*) from pg_database where datname = '$db'" 2>/dev/null \
                        | tr -d ' \r\n')" != "1" ]; then
                    n=0; break                      # missing (or unreadable) -> keep waiting
                fi
            done
            if [ "$n" = "1" ]; then
                [ "$waited" -gt 0 ] && echo "  postgres ready after ${waited}s ($want all present)"
                return 0
            fi
        fi
        waited=$((waited + 5))
        printf '.'                            # one dot per poll, not a new line
        sleep 5
    done
    printf '\n'
    echo "ERROR: postgres did not become ready within ${POSTGRES_READY_TIMEOUT_S:-300}s." >&2
    echo "       Dependent stacks (airflow, superset, dbt-docs) need the databases" >&2
    echo "       that postgres/init/01_databases.sql creates on FIRST init only." >&2
    echo "       Check: docker logs postgres | tail -30" >&2
    echo "       If PGDATA already exists, the init scripts do NOT re-run — see" >&2
    echo "       postgres/README.md for the in-place re-seed." >&2
    return 1
}

# 1. Dockhand — Docker management UI.
#    Has no dependencies on other stacks; starts first so it is available
#    for monitoring while everything else comes up.
start_or_fail dockhand

# 2. Homepage — service dashboard / landing page.
#    Reads Docker labels dynamically at request time, so it's useful immediately
#    and shows tiles as each service comes up. No dependencies on other stacks.
start_or_fail homepage

# 3. Postgres — shared EDW (Enterprise Data Warehouse) database.
#    Everything that stores persistent relational data depends on this:
#    Airflow (task metadata), Superset (dashboard definitions), Meltano
#    (pipeline state), and the grocery EDW itself.
#
#    Waited on by a readiness gate, not a fixed sleep (t_e348e37c). This
#    position in the start order exists because the dependent stacks connect
#    to databases that postgres's OWN init scripts create (postgres/init/
#    01_databases.sql -> airflow, superset, grocery). "Container is running"
#    is not that: it is true long before the databases exist.
#
#    The gate probes TCP, and that detail is load-bearing. The official image
#    boots a TEMPORARY server with `-c listen_addresses=''` (entrypoint.sh:297)
#    while it runs /docker-entrypoint-initdb.d/*, so a unix-socket
#    `pg_isready -U postgres` answers "accepting connections" DURING init —
#    the databases do not exist yet. That socket probe is the one AGENTS.md
#    documents, and adopting it verbatim here would reintroduce the exact
#    failure the fixed sleep was hiding, only faster and harder to read.
#    listen_addresses='' means the temp server is not listening on TCP at all,
#    so a successful TCP connect can only be the post-init server.
start_or_fail postgres
echo "  Waiting for postgres to be ready (databases + TCP accept)..."
if ! wait_for_postgres; then
    fail_stack "postgres readiness" 1
fi

# 3b. The credentialed door must actually open: global.env's POSTGRES_PASSWORD has
#     to authenticate, and the line has to mean ONE thing (t_f96d2f11).
#
#     "postgres is ready" and "the advertised superuser credential works" are two
#     different facts, and the stack has now been wrong about the second one for
#     months. global.env carried
#         POSTGRES_PASSWORD=postgres       # ${POSTGRES_PASSWORD} - Shared EDW password
#     and that is a value of `postgres` to compose (which strips the comment) and a
#     59-byte value ending in " - Shared EDW password" to docker's env-file parser.
#     Every compose stack kept working, so nothing noticed — until the monitoring
#     exporter built a DSN from the file and could not authenticate. A rebuild, a
#     rotation, or an operator holding this file hits the second reading.
#
#     So the gate asserts both halves and names the key when either fails: the two
#     readings agree (offline, no database needed) AND the literal reading opens
#     grocery as POSTGRES_USER (a TCP + sslmode=require connect, because pg_hba is
#     hostssl-only — a socket probe would take `local ... trust` and prove nothing).
#
#     Same failure policy as the readiness gate above and as schema-gate.sh below:
#     fail_stack, so --continue-on-error counts it instead of hiding it.
if [ -x "$STACKS/scripts/check-edw-credential.sh" ]; then
    echo ""
    echo "--- global.env: does POSTGRES_PASSWORD open the EDW? ---"
    CRED_RC=0
    bash "$STACKS/scripts/check-edw-credential.sh" || CRED_RC=$?
    if [ "$CRED_RC" != 0 ]; then
        echo "WARNING: the EDW credential in global.env did not pass its assertion." >&2
        echo "         Airflow, Superset, dbt-docs and CloudBeaver were started from the" >&2
        echo "         same file, so at least one of them is about to fail the same way." >&2
        echo "         Diagnose and repair: docs/edw-credential.md" >&2
        echo "         Report only (no database needed):" >&2
        echo "             bash $STACKS/scripts/check-edw-credential.sh --parse-only" >&2
        fail_stack "edw credential" "$CRED_RC"
    fi
else
    echo "  note: scripts/check-edw-credential.sh is not in this tree — the EDW credential"
    echo "        was NOT asserted (the tree predates t_f96d2f11)."
fi

# 4. Verisim Grocery — mock grocery data generator.
#    All-in-one container (postgres + API + UI + generator).  Uses its own
#    internal postgres on port 5499 as the data source; independent of the
#    shared EDW postgres.
#
#    The image is pinned BY DIGEST, but not in this repo's tracked file: the pin is
#    site-local (`verisim-grocery/.env`, VERISIM_IMAGE_DIGEST), because a slot runs
#    `git reset --hard origin/main` routinely and that reverts tracked files. On
#    2026-10-25 that revert started an older image, which bootstrapped the data dir
#    with the old schema.sql; the current image then could not seed against it and
#    crash-looped in silence (t_66647bbd). `pin-image.sh` is how the pin moves.
#
#    `schema-gate.sh` below is the second half of that lesson, and it is why this
#    stack has a step of its own: `bootstrap_database` only ever applies schema.sql
#    to a FRESH dir, and the boot-time reconcile runs as the generator's role, which
#    cannot ALTER the tables the entrypoint created as `postgres`. So a volume that
#    predates a schema change says so in one log line and otherwise looks fine until
#    the generator dies. The gate asks the same question out loud, after the stack is
#    up, and fails the boot instead of leaving a slot that reads healthy.
start_or_fail verisim-grocery
# 4b. Is the health probe in force the image's own? (t_14321053)
#
#    A compose `healthcheck:` REPLACES the image's HEALTHCHECK — it does not add a
#    second opinion. This stack used to declare a stats-row probe of its own, which
#    is why a generator that went FATAL seconds after its last tick read `healthy`
#    for the rest of a 5-minute window: the image's probe asks that question AND
#    asks supervisord for its verdict, and the stack's copy could not. The block is
#    gone; this asserts the deployed result, because "we deleted the block" is a
#    statement about the tree, not about the container.
#
#    Both halves fail a boot on purpose. A pin that predates the probe (the tracked
#    fallback is one) leaves the container with NO health status — `docker ps` says
#    `Up`, nothing says healthy, and that silence is the original incident in its
#    most expensive form. Same failure policy as schema-gate.sh below: fail_stack,
#    so --continue-on-error counts it instead of hiding it.
if [ -x "$STACKS/scripts/check-health-probe.sh" ]; then
    echo ""
    echo "--- verisim-grocery: is the health probe the image's own? ---"
    PROBE_RC=0
    bash "$STACKS/scripts/check-health-probe.sh" --container verisim-grocery || PROBE_RC=$?
    if [ "$PROBE_RC" != 0 ]; then
        echo "WARNING: the health probe on verisim-grocery is not the image's own." >&2
        echo "         A stack that answers a weaker question than its image reports" >&2
        echo "         healthy while the generator is dead — the defect t_14321053" >&2
        echo "         closed. See the two fixes named above (re-pin, or delete the" >&2
        echo "         'healthcheck:' block from verisim-grocery/compose.yaml)." >&2
        fail_stack "verisim-grocery health probe" "$PROBE_RC"
    fi
else
    echo "  note: scripts/check-health-probe.sh is not in this tree — the health"
    echo "        probe in force was NOT compared to the image's (t_14321053)."
fi
if [ -x "$STACKS/verisim-grocery/schema-gate.sh" ]; then
    echo ""
    echo "--- verisim-grocery: data dir vs this image's schema.sql ---"
    GATE_RC=0
    bash "$STACKS/verisim-grocery/schema-gate.sh" --check || GATE_RC=$?
    if [ "$GATE_RC" != 0 ]; then
        echo "WARNING: the verisim-grocery data dir does not match the running image." >&2
        echo "         AIRFLOW WILL INGEST FROM A SOURCE THAT CANNOT SEED. Repair" >&2
        echo "         (non-destructive, adds columns/indexes only):" >&2
        echo "             bash $STACKS/verisim-grocery/schema-gate.sh --apply" >&2
        fail_stack "verisim-grocery schema" "$GATE_RC"
    fi
else
    echo "  note: verisim-grocery/schema-gate.sh is not in this tree — the data dir's"
    echo "        schema was NOT checked against the image (the tree predates 261025)."
fi

# 4c. Verisim Support — the contact-centre source (t_f335d8ce).
#
#    Same shape as grocery: one all-in-one container (postgres + API + UI +
#    generator) on its own ports — 5501 postgres, 8013 api, 8503 ui — so both
#    industries run side by side on one slot. The image is pinned BY DIGEST in
#    verisim-support/compose.yaml (release 1.3.9, source commit 31c84f2); the
#    reviewed record is docs/image-pins.lock and the two move together.
#
#    Why it belongs BEFORE airflow: this stack owns `datalab_shared`, the network
#    airflow-worker joins, and `support_ingest_api` addresses the source as
#    `verisim-support` — a service name, never the host's IP (t_05b48b69: a stale
#    IP does not fail the ingest, it silently ingests a DIFFERENT instance's
#    dataset). A source that is not up makes those tasks fail to resolve, which is
#    the behaviour we want; an IP would have made them succeed against wrong data.
#
#    A fresh ${CONF}/verisim-support backfills ~30 days and then switches to
#    realtime by itself; there is no backfill flag and nothing to seed here.
start_or_fail verisim-support
# 4d. Is the health probe in force the image's own? (t_14321053, t_f335d8ce)
#
#    The same gate the grocery step runs, and the same failure policy. The stack
#    declares no `healthcheck:` of its own (deliberately — a compose block
#    REPLACES the image's), so what is in force must be the image's
#    generator-aware probe. A pin that predates it (verisim < 100c2bd) leaves the
#    container `Up` with NO health status at all — silence, not health — and a
#    generator that died seconds after its last tick reads fine for the rest of
#    the window.
if [ -x "$STACKS/scripts/check-health-probe.sh" ]; then
    echo ""
    echo "--- verisim-support: is the health probe the image's own? ---"
    SUPPORT_PROBE_RC=0
    bash "$STACKS/scripts/check-health-probe.sh" --container verisim-support || SUPPORT_PROBE_RC=$?
    if [ "$SUPPORT_PROBE_RC" != 0 ]; then
        echo "WARNING: the health probe on verisim-support is not the image's own." >&2
        echo "         Either the pin predates verisim 100c2bd, or" >&2
        echo "         verisim-support/compose.yaml has grown a 'healthcheck:' block" >&2
        echo "         that replaces it. Both are the defect t_14321053 closed." >&2
        fail_stack "verisim-support health probe" "$SUPPORT_PROBE_RC"
    fi
else
    echo "  note: scripts/check-health-probe.sh is not in this tree — the health"
    echo "        probe in force on verisim-support was NOT compared to the image's."
fi

# 5. Airflow — workflow orchestrator.
#    Runs grocery_ingest_api (API → EDW raw), grocery_dbt (dbt transform),
#    and grocery_complete_pipeline (both in sequence).
#    Built locally because the image includes dbt and its dependencies.
#    Runs DB migrations on first start (1-2 minutes).
start_or_fail airflow build

# 7. Superset — BI dashboards.
#    The superset-init container runs database migrations and creates the
#    admin user before the main server starts.  On first run, `superset init`
#    (role/permission sync) takes ~10-15 minutes — this is normal.
#    The main superset container waits for superset-init to finish before
#    accepting HTTP requests.
start_or_fail superset

# 7b. Finish a SUPERSET_SECRET_KEY re-encryption that a rotation had to defer.
#     generate-secrets.sh / install.sh rotate the key and re-encrypt the stored
#     connection secrets immediately when Superset is up. When it is down (a
#     rebuild started with --no-start, a rotation run against a stopped stack)
#     they leave a marker instead of skipping, and this is where it is drained:
#     Superset is now running on the NEW key, so its own migrator can move the
#     OLD ciphertext across and this script verifies every stored connection
#     decrypts afterwards. Without this the rotation would leave every stored
#     connection unreadable while /health stayed green (t_002d0cd4).
if [ -x "$STACKS/scripts/superset-secret-key.sh" ]; then
    bash "$STACKS/scripts/superset-secret-key.sh" drain || fail_stack "superset at-rest key" 1
fi

# 8. CloudBeaver — web-based database GUI.
#    Pre-configured with connections to the EDW and Verisim source DB.
#    No hard startup dependencies on other stacks.
start_or_fail cloudbeaver

# 8b. The dbt tree's two consumers must agree, and the tree must be writable by
#     both (t_fe7e5f21).
#
#     airflow-worker and dbt-docs both mount ${STACKS}/airflow/dbt/grocery.
#     dbt-docs' entrypoint runs `dbt deps`, which rmtree()s and re-extracts
#     dbt_packages/<pkg>; deleting a directory entry needs write permission on
#     its PARENT directory, not on the entry itself. Both containers run with
#     gid 0, so group-write on the directories is the one handle the two uids
#     share — "others" write must never be the fix.
#
#     Measured on CT107 (2026-12-06): the slot's airflow/.env and dbt-docs/.env
#     carried no AIRFLOW_UID, so airflow ran as its fallback 50000 while
#     dbt-docs ran as its own fallback 1000; the tree had just been restored
#     50000-owned at mode 2755, `dbt deps` hit EACCES on dbt_packages/dbt_date,
#     and the container crash-looped while :8082 answered 400 from the CSP
#     sidecar. init.sh converges these dir modes too, but a RESTORE or a tree
#     refresh is followed by start.sh, not by init.sh — so the convergence has
#     to live here as well.
#
#     The refusal is deliberate. A mismatched pair cannot be fixed by waiting,
#     and leaving dbt-docs restarting every few seconds buries the one useful
#     line in a Python traceback. Converge the modes, stop the container, name
#     the remedy, fail the stack.
DBT_TREE="$STACKS/airflow/dbt/grocery"

converge_dbt_tree_modes() { # same two finds as init.sh's "Restore dbt file modes"
    [ -d "$DBT_TREE" ] || return 0
    find "$DBT_TREE" -type d -exec chmod g+rwx,o-w {} + 2>/dev/null || true
    find "$DBT_TREE" -type d -exec chmod g+s {} + 2>/dev/null || true
}

container_uid() { # container_uid NAME -> uid half of .Config.User ('' if unset)
    docker inspect "$1" --format '{{.Config.User}}' 2>/dev/null | cut -d: -f1
}

assert_dbt_uid_agreement() {
    local airflow_uid dbt_uid
    airflow_uid="$(container_uid airflow-worker)"
    dbt_uid="$(container_uid dbt-docs)"
    # Both have to be set for the comparison to mean anything: an image-default
    # user renders '' and is not what this gate is about.
    if [ -z "$airflow_uid" ] || [ -z "$dbt_uid" ]; then
        return 0
    fi
    if [ "$airflow_uid" = "$dbt_uid" ]; then
        echo "  dbt tree: airflow-worker and dbt-docs both run as uid $airflow_uid"
        return 0
    fi
    cat >&2 <<EOF
ERROR: dbt-docs runs as uid $dbt_uid but airflow-worker runs as uid $airflow_uid.
       Both mount $DBT_TREE, and dbt-docs runs 'dbt deps' at start-up: it
       deletes and recreates dbt_packages/<pkg>, so on a tree the other uid owns
       at mode 2755 it dies with PermissionError and restart-loops behind a 400
       on :8082. Two different uid fallbacks caused this; state the uid once in
       BOTH env files (compose interpolates each service's own .env):

           grep -n '^AIRFLOW_UID=' $STACKS/airflow/.env $STACKS/dbt-docs/.env
           # add or correct AIRFLOW_UID=$airflow_uid in dbt-docs/.env (and airflow/.env)
           docker compose -f $STACKS/dbt-docs/compose.yaml up -d --force-recreate dbt-docs

       dbt-docs is being STOPPED rather than left to crash-loop.
EOF
    docker compose -f "$STACKS/dbt-docs/compose.yaml" stop dbt-docs >/dev/null 2>&1 || true
    return 1
}

# 9. dbt Docs — lightweight data catalog for dbt-managed models.
#    Generates the dbt docs site (model lineage, columns, tests) and serves it.
#    Started after airflow so the dbt project files are stable; needs postgres_network.
converge_dbt_tree_modes
start_or_fail dbt-docs
assert_dbt_uid_agreement || fail_stack "dbt-docs / airflow-worker uid agreement" 1

# 10. MinIO — S3-compatible object storage (data-lab#35 report export target).
#     Standalone; joins postgres_network so airflow-worker reaches it at
#     http://minio:9000. The export DAG uploads executive-report CSVs here.
start_or_fail minio

echo ""
if [ "$FAILURES" -gt 0 ]; then
    echo "=== $FAILURES stack(s) failed to start ==="
    echo ""
    exit 1
fi

# 11. Homepage's dashboard cache — invalidate it LAST, with every stack up.
#     Homepage v2.9.x keeps the dashboard payload in-process: utils/config/dashboard.js
#     caches `getDashboardData()` in memory-cache with NO TTL, and the cache is filled
#     by the FIRST request to `/`. This script starts homepage at step 2 so the landing
#     page is up while the rest comes online — so that first request (the container's
#     own healthcheck) sees only the stacks already running, and the server-rendered
#     page stays frozen at that subset. A browser re-fetches /api/services on load and
#     sees all of them; curl, and a JS-less client, read the frozen subset. So ask the
#     cache to drop once everything is up and let the next render rebuild it whole.
#     (v2.4.0 had no in-process cache but prerendered the whole page at BUILD time —
#     the "My First Group" defect, t_223fc97b — so this step is new with the re-pin.)
echo ""
echo "--- homepage: dashboard cache (all stacks are up) ---"
HOMEPAGE_REVALIDATE_RC=0
HOMEPAGE_REVALIDATE_OUT="$(docker exec homepage wget -qO- --header='Host: localhost' \
    http://localhost:3000/api/revalidate 2>&1)" || HOMEPAGE_REVALIDATE_RC=$?
if [ "$HOMEPAGE_REVALIDATE_RC" = "0" ]; then
    echo "invalidated: $HOMEPAGE_REVALIDATE_OUT"
else
    echo "WARNING: could not invalidate homepage's dashboard cache: $HOMEPAGE_REVALIDATE_OUT" >&2
    echo "         the served HTML may list only the stacks that were up at its first request." >&2
    echo "         The browser re-fetches /api/services, so the DOM is unaffected." >&2
fi

echo "=== All stacks started ==="
echo ""
echo "Notes:"
echo "  - Airflow runs DB migrations on first start (1-2 min)"
echo "  - Superset dashboard import runs in background (~10-15 min); check /tmp/superset-import.log"
echo "  - verisim-grocery self-bootstraps its grocery DB on first start"
echo "  - verisim-support self-bootstraps its support DB on first start (30-day backfill, then realtime)"
echo "  - dbt Docs: runs 'dbt docs generate' on startup (~30s) then serves on port 8082"
echo ""
