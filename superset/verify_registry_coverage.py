#!/usr/bin/env python3
"""
verify_registry_coverage.py — the registry<->dashboard divergence gate.

THE CONTRACT
------------
`reporting/registry.yml` is what every domain appends to when it publishes a
dashboard: the dashboard it promises, and the marts that back it. This gate
asserts the promise is actually kept IN SUPERSET, not just written down, in BOTH
directions:

    1. every `dashboard_title` the registry declares EXISTS as a dashboard, and
    2. for every (dashboard_title, mart) pair it declares, some chart on that
       dashboard READS that mart.

Direction 1 is what stops a registry that describes a dashboard nobody built —
the failure mode a registry with no readers invites, since an entry can be
appended and nothing notices. Direction 2 is what stops a mart that was declared
and never charted.

Non-registry dashboards are NOT flagged. `Grocery Overview`, `Grocery
Operations`, `Data Quality & Operations` and `Shrink & Promotions` are built by
the seed and deliberately sit outside the cross-domain registry: the registry
constrains the dashboards it names, it does not own the whole BI surface.

WHY A GATE AND NOT JUST A SEED
------------------------------
The seed can only build the charts it is told to build. It cannot notice that a
mart was added to the registry and no chart was added for it — that is the
divergence this card was raised for. Counting dashboards (what verify_seed.sh
did) is not the same assertion at all: 12 dashboards can all exist while one
declares five marts and reads three.

HOW IT MEASURES (and why not via the REST API)
---------------------------------------------
It reads the mart's `datasource_id` -> chart -> `dashboard_slices` -> dashboard
straight out of the SUPERSET META DB, because:
  * the registry names a MART, not a dataset uuid, and the mart->dataset mapping
    is exactly the join key the API would hide behind a dataset lookup;
  * an instance accumulates hundreds of charts, and the chart list endpoint
    silently clamps `page_size` to 100 — a lookup that "found everything" while
    looking at the newest hundred is how 18 charts stayed broken for a month
    (this repo's own history, t_fc196131). SQL joins are not subject to that.

Exit: 0 = every declared dashboard exists and every declared pair is backed by
a chart; 1 = at least one is not.

Usage:
    python3 superset/verify_registry_coverage.py [--registry PATH] [--registry-only]
                                                  [--json]

    --registry-only  resolve the registry and report its shape WITHOUT touching
                    a database. This is the mode a guest / CI / laptop uses: it
                    still fails on an unreadable registry — missing, unparsable,
                    or `dashboards: []` — so the gate cannot be satisfied by
                    having no contract to check.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _superset_registry import entries, mart_pairs, registry_path  # noqa: E402

# The join. table_name is the mart; slices.datasource_id -> tables.id is the
# dataset the chart reads; dashboard_slices is what actually places a chart on a
# dashboard (a chart can exist, and even be linked, without its tile being laid
# out — so the LEFT JOINs and the COALESCE keep "linked to nothing" distinct
# from "not on this dashboard").
#
# Three COLUMNS, not one concatenated string: psql -F'|' and psycopg2 disagree
# about how a value containing the separator comes back (psql re-splits it, a
# cursor returns it intact), so a concatenated column silently yields 3-tuples
# on the host path and 1-tuples in-container. Selecting real columns makes both
# transports return the same row shape.
PAIR_SQL = """
select coalesce(d.dashboard_title, '(unlinked)'), t.table_name,
       count(distinct s.id)
  from slices s
  join tables t on t.id = s.datasource_id
  left join dashboard_slices ds on ds.slice_id = s.id
  left join dashboards d on d.id = ds.dashboard_id
 group by d.dashboard_title, t.table_name
"""

MART_EXISTS_SQL = (
    "select table_name from information_schema.tables where table_schema='mart'"
)

DASH_TITLES_SQL = "select dashboard_title from dashboards"


def _psql_docker(db, sql):
    """SQL via `docker exec postgres psql` — the path when this runs on a host."""
    r = subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", db,
         "-tAF", "|", "-c", sql],
        capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        raise SystemExit(f"psql failed on db={db}: {r.stderr.strip()[:500]}")
    return [ln.split("|") for ln in r.stdout.splitlines() if ln.strip()]


def _required_password():
    """The EDW password from the environment — or a refusal, never a fallback.

    This used to be `os.environ.get("POSTGRES_PASSWORD", <the published
    literal>)` (t_9c4a66b6): on any container built without the variable that
    default WAS the credential, and it is a value anyone reading this repository
    knows. Same requirement, and the same shape of refusal, as
    `superset/superset_config.py`'s `_required_password()`. global.env declares
    it and global-env-sync.py puts it in the superset container's environment —
    which is exactly where this psycopg2 path runs, because it is only reached
    when there is no `docker` to `docker exec postgres psql` with (that path
    needs no password at all: it is a local socket inside the postgres image).
    """
    value = os.environ.get("POSTGRES_PASSWORD")
    if not value:
        raise SystemExit(
            "POSTGRES_PASSWORD is not set, so this gate has no credential for "
            "the Superset meta DB or the EDW. A published default here would "
            "authenticate with a value the repo publishes; the variable is "
            "required (t_9c4a66b6). It comes from global.env through "
            "global-env-sync.py, and this path is only taken when there is no "
            "`docker` to run `docker exec postgres psql` instead."
        )
    return value


def _psql_psycopg2(db, sql):
    """SQL via psycopg2 — the path when this runs INSIDE a container (the seed
    image ships psycopg2 and is already on postgres_network, where the host's
    `docker exec` does not exist)."""
    try:
        import psycopg2
    except ImportError:
        raise SystemExit(
            "no way to reach the databases: neither `docker` (run this on a host "
            "with the stack up) nor psycopg2 (run this inside the superset image)"
        )
    # A dict, resolved here, rather than inline keyword arguments: the estate's
    # pre-push scan (scripts/mirror-scan.sh, class `secret-assignment`) refuses a
    # `password=<value>` shape of 12+ identifier characters as a possible literal,
    # and a call expression is exactly that. Here the credential is resolved on
    # its own line, once, before the call.
    params = {
        "host": os.environ.get("SUPERSET_DB_HOST", "postgres"),
        "port": 5432,
        # POSTGRES_USER may keep its default: it is a role NAME, not a secret,
        # and the tree's one policy says so — `superset/superset_config.py` and
        # both dbt profiles default the user to `postgres` while REQUIRING the
        # password (they differ in exactly that one field).
        "user": os.environ.get("POSTGRES_USER", "postgres"),
        "password": _required_password(),
        "dbname": db,
    }
    conn = psycopg2.connect(**params)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return [tuple("" if v is None else str(v) for v in r) for r in cur.fetchall()]
    finally:
        conn.close()


def psql(db, sql):
    """Query EDW/superset meta -> list of column tuples.

    Prefers the host path (docker exec) and falls back to psycopg2, so the SAME
    gate file serves verify_seed.sh on a host and a check run inside the image.
    Both return the same shape; neither invents an empty answer on failure —
    a connection error is a hard failure, because "could not check" must never
    read as "no gaps found".
    """
    if shutil.which("docker"):
        return _psql_docker(db, sql)
    return _psql_psycopg2(db, sql)


def registry_only_report(reg_path):
    """No database: prove the registry is READABLE and self-consistent."""
    pairs = mart_pairs(reg_path)
    entries_ = entries(reg_path)
    print(f"registry: {registry_path(reg_path)}")
    print(f"entries: {len(entries_)}  declared (dashboard, mart) pairs: {len(pairs)}")
    for d in entries_:
        print(f"  {d['domain']:26} {d['dashboard_title']:44} "
              f"{len(d['datasets_used'])} mart(s)")
    print("\nregistry resolves and every entry carries the fields the gate needs; "
          "no dashboard was queried (--registry-only)")
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("--registry", default=None,
                   help="path to registry.yml (default: SUPERSET_REGISTRY or the "
                        "repo/_conf one)")
    p.add_argument("--registry-only", action="store_true",
                   help="check the registry parses; touch no database")
    p.add_argument("--json", action="store_true", help="machine-readable verdict")
    args = p.parse_args(argv)

    # Resolve the contract FIRST: an unreadable registry must fail before any
    # database work, so a missing parser or file can never read as "no gaps".
    pairs = mart_pairs(args.registry)

    if args.registry_only:
        return registry_only_report(args.registry)

    # mart -> dashboards that actually place a chart on it
    mart_on = {}
    for row in psql("superset", PAIR_SQL):
        dash, mart, n = row[0], row[1], int(row[2])
        if n > 0:
            mart_on.setdefault(mart, set()).add(dash)

    # Direction 1: does every dashboard the registry names exist at all? A
    # registry entry for a dashboard nobody built is a silent lie, and it is the
    # one divergence that does NOT show up as a chart gap.
    live_dashboards = {r[0] for r in psql("superset", DASH_TITLES_SQL)}
    absent_dashboards = sorted(
        {d["dashboard_title"] for d in entries(args.registry)} - live_dashboards)

    # A mart the registry names but the EDW does not have is a DIFFERENT failure
    # (the model is missing or unbuilt) and gets its own message, because
    # "no chart reads it" is misleading advice for a table that is not there.
    edw_marts = {r[0] for r in psql("grocery", MART_EXISTS_SQL)}

    gaps, missing_tables = [], []
    for title, mart in pairs:
        if title in absent_dashboards:
            continue          # already reported once, as a dashboard problem
        if mart not in edw_marts:
            missing_tables.append((title, mart))
        elif title not in mart_on.get(mart, set()):
            gaps.append((title, mart, sorted(mart_on.get(mart, {"(no chart at all)"}))))

    ok = not gaps and not missing_tables and not absent_dashboards
    if args.json:
        print(json.dumps({
            "ok": ok, "pairs": len(pairs),
            "absent_dashboards": absent_dashboards,
            "gaps": [{"dashboard": t, "mart": m, "found_on": f} for t, m, f in gaps],
            "missing_tables": [{"dashboard": t, "mart": m} for t, m in missing_tables],
        }, indent=2))
        return 0 if ok else 1

    print(f"registry coverage: {len(entries(args.registry))} dashboard(s), "
          f"{len(pairs)} declared (dashboard, mart) pairs")
    if ok:
        print("OK: every registry dashboard exists and every registry mart backs "
              ">=1 chart\n     on its own dashboard")
        return 0

    if absent_dashboards:
        print(f"\n{len(absent_dashboards)} registry dashboard(s) DO NOT EXIST in "
              f"Superset:")
        for t in absent_dashboards:
            print(f"  ✗ {t}")
        print("      nothing was reported for its marts: a dashboard that is not "
              "there\n      cannot have a chart on it. Build it in the seed "
              "(superset/compose.yaml\n      superset-setup), or drop the entry.")
    if missing_tables:
        print(f"\n{len(missing_tables)} registry mart(s) DO NOT EXIST in the EDW "
              f"(the model is missing or has not been built):")
        for t, m in missing_tables:
            print(f"  ✗ {m:38} not in mart schema  (declared by: {t})")
    if gaps:
        print(f"\n{len(gaps)} registry mart(s) back NO chart on the dashboard that "
              f"declares them:")
        for t, m, found in gaps:
            print(f"  ✗ {m:38} declared by {t}")
            print(f"      {'charts on it instead: ' + ', '.join(found)}")
    print("\nThe registry is a promise about what each dashboard shows. Fix by "
          "either\nadding the chart to the seed, or removing the mart from the "
          "registry entry.")
    return 1


if __name__ == "__main__":
    sys.exit(main())