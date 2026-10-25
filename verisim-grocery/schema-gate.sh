#!/usr/bin/env bash
# schema-gate.sh — does this slot's data dir still match the image's schema.sql?
#
# WHY THIS EXISTS (t_66647bbd, 2026-10-25)
#
# `bootstrap_database` applies `schema.sql` ONLY when `control.generator_state` is
# absent, so an existing data dir never receives a schema change that way. The
# image's remedy is `schema_reconcile.run_reconcile()`, which plans the difference
# and applies it statement by statement — but it runs on the GENERATOR's connection,
# and on the standalone image `entrypoint.sh` created every table as `postgres` while
# the generator connects as `verisim`. So on a real volume most of the plan is
# REFUSED and the generator boots (or does not) against a data dir it just failed to
# converge:
#
#   Schema reconcile applied 30 of 91 planned statements (0 tables, 1 columns,
#   79 indexes, 11 schemas); 61 refused. ... Run the outstanding DDL as the owner.
#
# That warning is accurate and it is buried in `/var/log/supervisor/generator.log`.
# On 2026-10-25 a stale-image bootstrap left `inv.products` without `supplier_id`;
# the current image then crash-looped in `seed_all` every 4 s for ~40 minutes while
# `docker ps` said `healthy` (the healthcheck was `pg_isready`). The repair was one
# `ALTER TABLE` run as `postgres` — this script is that repair, and the report that
# should have come before it.
#
# WHAT IT DOES
#
#   * reads `schema.sql` from the RUNNING container — i.e. what this image expects,
#     not what the tree happens to contain;
#   * answers the question from the live CATALOG: which schemas / tables / columns /
#     indexes named by schema.sql are absent from this volume?
#   * `--check` (default) prints them and exits 1;
#   * `--apply` converges with the image's OWN planner
#     (`schema_reconcile.run_reconcile`) as `postgres` — the owner role — then
#     re-asks the catalog question and exits 0 only when nothing is missing.
#
# The APPLY is delegated on purpose: "what does this image's schema.sql say" already
# has one implementation in this image, and a second one here would be a second
# answer. The CHECK is not delegated, because `plan_reconcile` emits every
# `CREATE INDEX IF NOT EXISTS` unconditionally (correct for applying — an index may
# need its table created first — but it means the plan never shrinks to nothing, so
# it cannot answer "is this volume converged"). Measured on a throwaway volume:
# after a successful --apply the plan still listed all 79 indexes while the catalog
# was complete.
#
# Read-only unless `--apply`. `--apply` adds columns, indexes, tables and schemas; it
# never drops, rewrites or reorders anything (see schema_reconcile's module docstring
# for what it deliberately will not do). A `NOT NULL` column with no default cannot
# be added to a populated table at all — it is reported and named, not invented.
#
# USAGE
#   schema-gate.sh [--check]        report drift; exit 1 if there is any
#   schema-gate.sh --apply          converge as the owner role, then re-check
#   schema-gate.sh --wait 180       seconds to wait for postgres to answer (def 120)
#   schema-gate.sh --container X    default: verisim-grocery
#
# EXIT  0 no drift  1 drift (or drift left after --apply)  2 could not ask
set -euo pipefail

CONTAINER="${CONTAINER:-verisim-grocery}"
MODE=check
WAIT=120

while [ $# -gt 0 ]; do
  case "$1" in
    --check)     MODE=check; shift ;;
    --apply)     MODE=apply; shift ;;
    --wait)      WAIT="${2:-}"; shift 2 ;;
    --container) CONTAINER="${2:-}"; shift 2 ;;
    -h|--help)   awk 'NR>1 && /^set /{exit} NR>1 {sub(/^# ?/,""); print}' "$0"; exit 0 ;;
    *)           echo "schema-gate: unknown argument '$1' (--help)" >&2; exit 2 ;;
  esac
done
case "$WAIT" in ''|*[!0-9]*) echo "schema-gate: --wait wants a whole number of seconds" >&2; exit 2 ;; esac

say() { printf '  %-10s %s\n' "$1" "$2"; }

if ! docker inspect "$CONTAINER" >/dev/null 2>&1; then
  echo "schema-gate: no container '$CONTAINER' on this host — nothing to ask" >&2
  exit 2
fi
STATE="$(docker inspect "$CONTAINER" --format '{{.State.Status}}')"
if [ "$STATE" != "running" ]; then
  echo "schema-gate: '$CONTAINER' is $STATE — start it first (this check reads the" >&2
  echo "             image's schema.sql and the live catalog from inside it)" >&2
  exit 2
fi

REF="$(docker inspect "$CONTAINER" --format '{{.Config.Image}}')"
ID="$(docker inspect "$CONTAINER" --format '{{.Id}}')"
say "image" "$REF"

# Wait for postgres. `pg_isready` is the right probe HERE — this asks "can I read the
# catalog", not "is the stack doing its job" (that is compose's healthcheck).
waited=0
until docker exec "$CONTAINER" psql -U postgres -tAc 'select 1' >/dev/null 2>&1; do
  if [ "$waited" -ge "$WAIT" ]; then
    echo "schema-gate: postgres in '$CONTAINER' did not answer within ${WAIT}s" >&2
    exit 2
  fi
  [ $((waited % 15)) -eq 0 ] && say "wait" "postgres not accepting yet (${waited}s/${WAIT}s)"
  sleep 5; waited=$((waited + 5))
done

# Runs INSIDE the container: the image's own schema.sql and planner, and a catalog
# connection as `postgres` (owner of every relation the entrypoint created) so
# `--apply` is not refused the way the generator's role is.
set +e
docker exec -i "$CONTAINER" /app/venv/bin/python - "$MODE" <<'PY'
"""Report (or converge) what this image's schema.sql wants and the volume lacks.

The plan comes from the image (`schema_reconcile`); the verdict comes from the
catalog. Both are needed — see the CREATE INDEX note in the block comment.
"""
import os
import sys

sys.path.insert(0, '/app/generator')
import psycopg2                      # noqa: E402
import schema_reconcile as rec       # noqa: E402

mode = sys.argv[1] if len(sys.argv) > 1 else 'check'
db = os.environ.get('POSTGRES_DB') or 'grocery'
SCHEMA_FILE = '/app/generator/schema.sql'

conn = psycopg2.connect(dbname=db, user='postgres', host='/var/run/postgresql')

with open(SCHEMA_FILE) as f:
    SQL = f.read()


def wanted():
    """(schemas, {table: [columns]}, {(index, table)}) as schema.sql declares them."""
    schemas, tables, indexes = set(), {}, set()
    for stmt in rec.split_statements(SQL):
        flat = ' '.join(stmt.split())
        m = rec._CREATE_SCHEMA_RE.match(flat)
        if m:
            schemas.add(m.group(1).lower())
            continue
        m = rec._CREATE_INDEX_RE.match(flat)
        if m:
            indexes.add((m.group(1).lower(), m.group(2).lower()))
            continue
        m = rec._CREATE_TABLE_RE.match(flat)
        if m:
            tables[m.group(1).lower()] = [n for n, _ in rec.columns_of(stmt)]
    return schemas, tables, indexes


def have():
    """The same three shapes, from the live catalog."""
    with conn.cursor() as cur:
        cur.execute("select nspname from pg_namespace")
        schemas = {str(r[0]).lower() for r in cur.fetchall()}

        cur.execute("""
            select table_schema || '.' || table_name, column_name
            from information_schema.columns
            where table_schema not in ('pg_catalog', 'information_schema')
        """)
        tables = {}
        for rel, col in cur.fetchall():
            tables.setdefault(str(rel).lower(), set()).add(str(col).lower())

        cur.execute("select indexname, schemaname || '.' || tablename from pg_indexes")
        indexes = {(str(n).lower(), str(r).lower()) for n, r in cur.fetchall()}
    return schemas, tables, indexes


def gaps():
    w_s, w_t, w_i = wanted()
    h_s, h_t, h_i = have()
    missing_schemas = sorted(w_s - h_s)
    missing_tables = sorted(t for t in w_t if t not in h_t)
    missing_columns = []
    for table in sorted(w_t):
        if table not in h_t:
            continue                      # already counted as a missing table
        for col in w_t[table]:
            if col not in h_t[table]:
                missing_columns.append((table, col))
    missing_indexes = sorted('%s.%s' % (rel, name) for name, rel in (w_i - h_i))
    return missing_schemas, missing_tables, missing_columns, missing_indexes


def count(m):
    return sum(len(x) for x in m)


def report(m):
    ms, mt, mc, mi = m
    if ms:
        print('      schemas missing: ' + ', '.join(ms))
    if mt:
        print('      tables missing: %d' % len(mt))
        for t in mt:
            print('        ' + t)
    for table, col in mc:
        print('      column missing: %s.%s' % (table, col))
    if mi:
        print('      indexes missing: %d' % len(mi))
        for i in mi[:8]:
            print('        ' + i)
        if len(mi) > 8:
            print('        ... %d more' % (len(mi) - 8))


missing = gaps()
if count(missing) == 0:
    print("  schema     this data dir matches the image's schema.sql "
          "(schemas, tables, columns and indexes)")
    conn.close()
    sys.exit(0)

print("  drifted    %d item(s) that this image's schema.sql declares and this data "
      "dir does not have" % count(missing))
report(missing)
print()

if mode != 'apply':
    print('  A data dir in this state can leave the generator unable to seed —')
    print('  which, before 2026-10-25, looked exactly like a healthy container.')
    print('  Converge it (non-destructive; adds only) with:')
    print('      bash verisim-grocery/schema-gate.sh --apply')
    conn.close()
    sys.exit(1)

# --- converge with the image's plan, as the owner -----------------------------
live = {}
with conn.cursor() as cur:
    cur.execute("""
        select table_schema || '.' || table_name, column_name
        from information_schema.columns
        where table_schema not in ('pg_catalog', 'information_schema')
    """)
    for rel, col in cur.fetchall():
        live.setdefault(str(rel).lower(), set()).add(str(col).lower())

out = rec.run_reconcile(conn, SQL, live_tables=live, seed_row_present=True)
print('  applied    %d/%d planned statement(s), %d refused'
      % (out['applied'], out['planned'], out['failed']))

missing = gaps()
if count(missing) == 0:
    print("  result     converged: the data dir now matches this image's schema.sql")
    conn.close()
    sys.exit(0)

print('  result     %d item(s) STILL missing after --apply:' % count(missing))
report(missing)
print()
print('  The planner cannot add a NOT NULL column with no default to a populated')
print('  table, and it does not add table-level constraints to an existing table.')
print('  Those need a real migration (backfill, then ALTER) — this gate will not')
print('  invent one; it names what is left.')
conn.close()
sys.exit(1)
PY
rc=$?
set -e

case "$rc" in
  0) say "result" "in step: the data dir matches the image's schema.sql" ;;
  1) say "result" "DRIFT: this data dir is missing things the running image's schema.sql declares" ;;
  *) say "result" "the check could not run (exit $rc)" ;;
esac
say "container" "$CONTAINER ${ID:0:19}"
exit "$rc"
