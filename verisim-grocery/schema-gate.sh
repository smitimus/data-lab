#!/usr/bin/env bash
# schema-gate.sh — does this slot's data dir still match the image's schema.sql?
#
# WHY THIS EXISTS (t_66647bbd, 2026-10-25)
#
# `bootstrap_database` applies `schema.sql` ONLY when `control.generator_state` is
# absent, so an existing data dir never receives a schema change that way. The
# image's remedy is `schema_reconcile.run_reconcile()`, which plans the difference
# and applies it statement by statement — but it runs on the GENERATOR's
# connection, and on the standalone image `entrypoint.sh` created every table as
# `postgres` while the generator connects as `verisim`. So on a real volume most
# of the plan is REFUSED and the generator boots (or does not) against a data dir
# it just failed to converge:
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
#   * reads the live catalog from the same container's postgres;
#   * asks the image's OWN planner (`schema_reconcile.plan_reconcile`) for the
#     difference — no SQL parsing is reimplemented here, so this cannot drift from
#     what the generator itself would have tried;
#   * `--check` (default) prints the outstanding statements and exits 1;
#   * `--apply` runs them as `postgres` (the owner), each in its own transaction,
#     then re-plans and exits 0 only when nothing is left.
#
# It is read-only unless `--apply` is given. `--apply` adds columns and indexes and
# creates missing tables/schemas; it never drops, rewrites or reorders anything
# (see schema_reconcile's module docstring for what it deliberately will not do).
#
# USAGE
#   schema-gate.sh [--check]        report drift; exit 1 if there is any
#   schema-gate.sh --apply          converge it as the owner role, then re-check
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

# Wait for postgres. `pg_isready` is the right probe HERE (this is a "can I ask the
# catalog" gate, not a health claim) — the flow-level healthcheck is compose's job.
waited=0
until docker exec "$CONTAINER" psql -U postgres -tAc 'select 1' >/dev/null 2>&1; do
  if [ "$waited" -ge "$WAIT" ]; then
    echo "schema-gate: postgres in '$CONTAINER' did not answer within ${WAIT}s" >&2
    exit 2
  fi
  [ $((waited % 15)) -eq 0 ] && say "wait" "postgres not accepting yet (${waited}s/${WAIT}s)"
  sleep 5; waited=$((waited + 5))
done

# The check itself. Runs INSIDE the container so it can use the image's own
# planner and schema.sql; connects as `postgres` (owner of every relation the
# entrypoint created) so `--apply` is not refused the way the generator's role is.
set +e
docker exec -i "$CONTAINER" /app/venv/bin/python - "$MODE" <<'PY'
"""Report (or converge) the difference between the data dir and schema.sql.

Deliberately delegates the plan to the image's own schema_reconcile module: the
question "what is this image's schema.sql missing from this volume" already has
one implementation in this image, and a second one here would be a second answer.
"""
import os
import sys

sys.path.insert(0, '/app/generator')
import psycopg2                      # noqa: E402
import schema_reconcile as rec       # noqa: E402

mode = sys.argv[1] if len(sys.argv) > 1 else 'check'
db = os.environ.get('POSTGRES_DB') or 'grocery'

conn = psycopg2.connect(dbname=db, user='postgres', host='/var/run/postgresql')
conn.autocommit = False

LIVE_SQL = """
    SELECT table_schema || '.' || table_name, column_name
    FROM information_schema.columns
    WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
"""


def live_relations():
    live = {}
    with conn.cursor() as cur:
        cur.execute(LIVE_SQL)
        for rel, col in cur.fetchall():
            live.setdefault(rel, set()).add(str(col).lower())
    return live


def plan():
    with open('/app/generator/schema.sql') as f:
        sql = f.read()
    # seed_row_present: this volume has a control row by construction (it reached
    # here through a boot), and re-inserting it would create a second row with
    # state_id = 2 that every `WHERE state_id = 1` in the generator would ignore.
    return rec.plan_reconcile(sql, live_tables=live_relations(), seed_row_present=True)


def describe(statements):
    """Group the plan by relation — 91 flat statements is not a report."""
    schemas = [s for s in statements if s.upper().startswith('CREATE SCHEMA')]
    if schemas:
        print(f'      {len(schemas)} schema(s) missing')
    by_rel = {}
    for s in statements:
        if s.upper().startswith('CREATE SCHEMA'):
            continue
        by_rel.setdefault(rec._relation_of(s), []).append(s)
    for rel in sorted(by_rel):
        ss = by_rel[rel]
        kinds = []
        if any(s.upper().startswith('CREATE TABLE') for s in ss):
            kinds.append('table missing')
        cols = [s.split(' ADD COLUMN IF NOT EXISTS ', 1)[1].split()[0]
                for s in ss if ' ADD COLUMN IF NOT EXISTS ' in s]
        if cols:
            kinds.append('columns missing: ' + ', '.join(cols))
        idx = sum(1 for s in ss if 'INDEX' in s.upper())
        if idx:
            kinds.append(f'{idx} index(es) missing')
        print(f'      {rel:34s} {"; ".join(kinds)}')


planned = plan()
print(f'  {"planned":10s} {len(planned)} statement(s) ({rec.plan_summary(planned)})'
      if planned else '  schema     the data dir matches this image\'s schema.sql')

if not planned:
    conn.close()
    sys.exit(0)

describe(planned)
print()
if mode != 'apply':
    print('  What these are:')
    for s in planned[:12]:
        print(f'      {s[:150]}')
    if len(planned) > 12:
        print(f'      … {len(planned) - 12} more')
    print()
    print('  A data dir in this state can leave the generator unable to seed —')
    print('  which, before 2026-10-25, looked exactly like a healthy container.')
    print('  Converge it (non-destructive; adds only) with:')
    print('      bash verisim-grocery/schema-gate.sh --apply')
    conn.close()
    sys.exit(1)

out = rec.run_reconcile(conn, open('/app/generator/schema.sql').read(),
                        live_tables=live_relations(), seed_row_present=True)
print(f'  {"applied":10s} {out["applied"]}/{out["planned"]} statement(s), '
      f'{out["failed"]} refused')

left = plan()
if left:
    print(f'  {"still":10s} {len(left)} statement(s) outstanding after --apply:')
    describe(left)
    for s in left:
        with conn.cursor() as cur:
            try:
                cur.execute(s)
                conn.commit()
                print(f'      ok   {s[:110]}')
            except Exception as exc:                     # noqa: BLE001
                conn.rollback()
                print(f'      FAIL {s[:80]} — {type(exc).__name__}: {str(exc).splitlines()[0][:90]}')
    left = plan()
conn.close()
sys.exit(0 if not left else 1)
PY
rc=$?
set -e

case "$rc" in
  0) say "result" "in step: the data dir matches the image's schema.sql" ;;
  1) say "result" "DRIFT: this data dir predates the running image's schema.sql (above)" ;;
  *) say "result" "the check could not run (exit $rc)" ;;
esac
say "container" "$CONTAINER ${ID:0:19}"
exit "$rc"
