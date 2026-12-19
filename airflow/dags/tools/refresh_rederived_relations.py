#!/usr/bin/env python3
"""Mirror the relations a SOURCE prune re-derives into the EDW's raw layer.

WHY THIS EXISTS (t_228c84fa)
----------------------------
`grocery_retention`'s source half does not merely delete rows. For a relation with
DERIVED state it deletes and then calls the source's own repair in the same
transaction (`apply_retention.SOURCE_REDERIVE`, today
`pos.rechain_loyalty_ledger(uuid[])`). That repair REWRITES columns of rows the EDW
already holds: every surviving `balance_after` shifts by the value the deleted prefix
carried, and `points_redeemed` can be cut by the clamp.

The EDW's copy of the relation is landed by an INCREMENTAL route watermarked on
`created_at`. A rewrite keeps `created_at`, so no window can ever see it: the ingest
copies a row once, and from then on the EDW holds the generation that was current at
that instant. Measured on dev/106, 2026-12-09:

  * the source's `pos.loyalty_point_transactions` held 45,748 rows and was
    pairwise-consistent — the nightly prune had re-chained it (the source's
    `ops.retention_runs` records 1,092 rows deleted on 12-08 and 1,446 on 12-09, each
    with the re-derive in `detail`);
  * raw `raw_pos.loyalty_point_transactions` held 47,720 rows. Across the 28 affected
    members, 215 rows did not exist at the source any more (the EDW keeps a day more)
    and 1,939 of the 1,969 rows both sides shared carried a different `balance_after`;
  * `assert_loyalty_points_balance` reported 29 rows, and every one is a member's
    NEWEST row carrying the generation the source had when it was read, against a
    predecessor read before an earlier prune. The source, the staging model and the
    test were all correct; the EDW copy was a mixture of generations;
  * ONE `full` reload of the relation (45,748 distinct rows landed vs 45,748
    advertised) took the assertion to 0. Same staging model, same test.

So the re-derive needs a MIRROR on the EDW side, and it must be a reload rather than a
delete: only the source can compute the values its repair wrote. This tool is that
mirror. `grocery_retention` runs it as its last task, after `verify_source` has proved
the source is whole, and it reloads every relation in `SOURCE_REDERIVE` through that
relation's own ingest route with `strategy="full"` — the same operator path used to heal
a relation (`grocery_ingest_api.ingest_table`), so the read, the paging and the
reconciliation are not re-implemented here.

WHY A FULL RELOAD AND NOT A WIDER WINDOW: the shift is ABSOLUTE. The chain is
re-chained from zero, so it moves rows the ingest read weeks ago; no watermark, lookback
or reach can reach them. Only re-reading the relation can.

IT CARRIES THE ROW'S PARENTS WITH IT. A mirror moves the child's read instant forward,
so the routes it references (`REFERENCING_ROUTES`, which the ingest runs child-first for
exactly this reason) must move forward too, or a ledger row written in the gap points at
a transaction the EDW has not read yet. Measured on dev/106 2026-12-09 08:11Z: mirroring
the ledger alone left one row (`5adb77a4-…`, parent transaction `49e61a70-…`, both
written 01:57 ET) whose parent had not been read since 06:01Z, and
`assert_loyalty_activity_uses_business_clock` reported 2 rows over it. So after the
reload this tool re-reads each referenced route the way ITS OWN registry entry says
(incremental stays incremental; only the re-derived relation needs a reload), parents
last, in a TOPOLOGICAL order — for every declared edge the child is read before the
parent it references. A DFS pre-order is not that order: when two paths reach one
parent (`A→B, A→C, B→D, C→D`) it emits `A, B, D, C` and reads the parent `D` before
the child `C`, which re-opens the same orphan class (t_7182a9d9). Today's ancestor
graph is NOT a tree, so the agreement between the two is not structural: the subgraph
reachable from `pos_loyalty_point_transactions` is 6 routes and 6 edges (a tree of six
would have five) and already contains a diamond — `pos_transactions → hr_locations`
and `pos_transactions → hr_employees → hr_locations` — so `pos_transactions` has two
parents. What makes the two orders agree on this registry is the pre-order's SORTED
parent walk reaching `hr_employees` before `hr_locations`, which happens to be a valid
topological order: alphabetical luck, not shape. A pre-order reorders nothing today;
it would re-open the orphan class for any registry where it emits a parent before its
child.

WHAT IT REFUSES:
  * a `--table` that is not in `SOURCE_REDERIVE` — the mirror exists for re-derived
    relations, and a reload of anything else is an unasked-for truncate;
  * a source it cannot count (a blind reload truncates first);
  * a source that reports 0 rows (an empty or half-provisioned source must not empty
    the EDW copy).

Usage (inside the airflow worker):
    python /opt/airflow/dags/tools/refresh_rederived_relations.py \
        --json /opt/airflow/data/retention-refresh.json --run-id <dag run id>
    python ... --dry-run            # what would be reloaded, nothing written
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
DAGS_DIR = os.path.dirname(HERE)
for _path in (HERE, DAGS_DIR):
    if _path not in sys.path:
        sys.path.insert(0, _path)

REPORT_DEFAULT = "/opt/airflow/data/retention-refresh.json"

# Airflow 3 blocks the metastore from DAG code by rewriting
# AIRFLOW__DATABASE__SQL_ALCHEMY_CONN to `airflow-db-not-allowed:///` in every task
# subprocess (`airflow/sdk/execution_time/supervisor.py:block_orm_access`). The SQLAlchemy
# this image ships rejects the hyphen in that scheme, so *merely importing* `airflow`
# raises `ArgumentError: Could not parse SQLAlchemy URL from given URL string` — and
# `route_of()` imports `grocery_ingest_api`, which imports `airflow.operators.python`.
# Measured on dev/106, 2026-12-13: `refresh_rederived` failed 2/2 at
# `grocery_ingest_api.py:104`, before this tool did any work, with every other task in
# the run green (they never import airflow).
#
# The value is a deliberately unusable placeholder, never a connection, so replacing it
# with one that parses keeps the block exactly as Airflow intended: this tool never opens
# the metastore, and an accidental connect to 127.0.0.1:1 fails as fast as the sentinel
# would. `airflow_db_not_allowed:///` is NOT an option — SQLAlchemy then fails on the
# unknown dialect at engine construction.
BLOCKED_CONN = "airflow-db-not-allowed:///"
UNBLOCKED_CONN = "postgresql+psycopg2://blocked@127.0.0.1:1/blocked"


def unblock_airflow_metadata_sentinel() -> None:
    """Make the task supervisor's blocked DSN parseable, without unblocking the DB."""
    for key in ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW__CORE__SQL_ALCHEMY_CONN"):
        if os.environ.get(key, "").startswith(BLOCKED_CONN):
            os.environ[key] = UNBLOCKED_CONN


# At import, not in main(): every path into `grocery_ingest_api` is lazy (`route_of`,
# `registered_strategy`, `ingest_columns`), so a main()-only call would still leave the
# three of them exposed to a future caller that never reaches main.
unblock_airflow_metadata_sentinel()


def rederived_relations() -> list[str]:
    """The raw relations the source prune re-derives — the tool's whole scope.

    Read from the registry rather than repeated here: the day a second relation gains a
    repair, the mirror must pick it up without a second edit (and the retention suite
    pins that the two lists cannot disagree).
    """
    from apply_retention import SOURCE_REDERIVE  # noqa: E402  (tools/ is on sys.path)

    return sorted(SOURCE_REDERIVE)


def source_rows(relation: str) -> int:
    """`count(*)` on the source, for the refusal and for the report.

    `relation` is the EDW's raw name (`raw_pos.loyalty_point_transactions`); the source
    spells the same table `pos.loyalty_point_transactions`, and `SOURCE_SCHEMA_MAP` is
    the one place that mapping lives.
    """
    import psycopg2  # noqa: E402  (only the runtime stack has it)
    from apply_retention import source_dsn, to_source_name  # noqa: E402

    with psycopg2.connect(source_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute(f"select count(*) from {to_source_name(relation)}")
            return int(cur.fetchone()[0])


def route_of(relation: str) -> str:
    """The ingest route that lands `relation`, or a refusal."""
    import grocery_ingest_api as gia  # noqa: E402  (imported lazily: builds a DAG)
    from apply_retention import to_source_name  # noqa: E402

    # `SOURCE_RELATIONS` keys on the route and names the relation the way the SOURCE
    # spells it; `SOURCE_REDERIVE` names the EDW's raw relation. Compare in one space.
    source_name = to_source_name(relation)
    route = next((name for name, rel in gia.SOURCE_RELATIONS.items()
                  if rel == source_name), None)
    if route is None:
        raise SystemExit(
            f"REFUSED: {relation} (source {source_name}) is in "
            f"apply_retention.SOURCE_REDERIVE but no ingest route names that relation, "
            f"so there is nothing to read it from"
        )
    return route


def referencing_edges() -> list[tuple[str, str]]:
    """`(child route, parent route)` pairs the ingest declares — `REFERENCING_ROUTES`.

    The ingest runs each child BEFORE the parent it names, so the order this tool
    reads in has to honour the same pairs. Read from `grocery_ingest_api` rather than
    repeated here, for the same reason `SOURCE_REDERIVE` is: the registry is the one
    place the read order lives.
    """
    import grocery_ingest_api as gia  # noqa: E402

    return list(gia.REFERENCING_ROUTES)


def read_order(route: str, edges: list[tuple[str, str]] | None = None) -> list[str]:
    """`route` first, then every route it references — parents LAST, transitively.

    The ingest's own rule (`REFERENCING_ROUTES`, child read first) exists so a parent's
    window END covers everything its child just read. A mirror that moves the CHILD
    forward without moving its parents forward breaks exactly that: measured on
    dev/106 2026-12-09 08:11Z, mirroring the ledger alone left one ledger row
    (`5adb77a4-…`, parent transaction `49e61a70-…`, both written 01:57 ET) whose parent
    had not been read since 06:01Z, and `assert_loyalty_activity_uses_business_clock`
    reported 2 rows over it (one per arm that sees a parentless child). So the mirror
    carries its referenced routes with it, each read the way its own registry entry
    says (incremental stays incremental — only the re-derived relation needs a reload).

    The order is TOPOLOGICAL, not a DFS pre-order (t_7182a9d9). The first version
    appended a node as it was visited, which is a pre-order, and a pre-order is a
    topological order only while it happens to emit every child before the parent it
    references. With two paths into one route — `A→B, A→C, B→D, C→D` — it emitted
    `A, B, D, C` and read the parent `D` before the child `C`, re-opening the very
    orphan class above. That shape is not hypothetical: the subgraph reachable from
    `pos_loyalty_point_transactions` on today's registry is 6 routes and 6 edges (a tree
    of six would have five) and already contains a diamond — `pos_transactions →
    hr_locations` and `pos_transactions → hr_employees → hr_locations` — so
    `pos_transactions` has two parents — the shape is already here, not a future risk.
    That is why the scope is read from the registry instead of hardcoded. So: Kahn's
    algorithm over the subgraph reachable from `route`, emitting a parent only once every
    route that references it has been emitted. The old pre-order is kept as the TIE-BREAK
    (lowest pre-order index first). It reorders nothing today, but not because the shape
    is a tree: the pre-order's SORTED parent walk reaches `hr_employees` before
    `hr_locations`, which happens to be a valid topological order, so the two agree by
    that tie-break. Only a registry where the pre-order emits a parent before its child
    is reordered.

    `edges` is `REFERENCING_ROUTES` by default; the test passes its own list so the
    ordering can be proved without importing the DAG module (which builds a DAG).
    """
    pairs = list(referencing_edges() if edges is None else edges)

    parents: dict[str, set[str]] = {}
    children: dict[str, set[str]] = {}
    for child, parent in pairs:
        parents.setdefault(child, set()).add(parent)
        children.setdefault(parent, set()).add(child)

    # The pre-order the old walk produced, used only to break ties. Deterministic: the
    # parents of each node are visited in sorted order, as they always were.
    rank: dict[str, int] = {}

    def visit(name: str) -> None:
        if name in rank:
            return
        rank[name] = len(rank)
        for parent in sorted(parents.get(name, ())):
            visit(parent)

    visit(route)

    # Child-first Kahn: a route may be read once every route that REFERENCES it has
    # been read, or a parent's coverage end lands before its child's read instant.
    remaining = set(rank)
    order: list[str] = []
    while remaining:
        ready = [name for name in remaining
                 if not (children.get(name, set()) & remaining)]
        if not ready:
            raise RuntimeError(
                "REFERENCING_ROUTES has a cycle, so there is no read order that puts "
                "every child before its parent: "
                + ", ".join(sorted(remaining))
            )
        ready.sort(key=lambda name: rank[name])
        order.append(ready[0])
        remaining.discard(ready[0])
    return order


def load_route(route: str, strategy: str | None = None) -> dict:
    """Load one route through `ingest_table`, defaulting to its registry strategy."""
    import grocery_ingest_api as gia  # noqa: E402

    config = next((c for c in gia.TABLE_CONFIGS if c[0] == route), None)
    if config is None:
        raise SystemExit(f"REFUSED: route {route!r} has no TABLE_CONFIGS entry")
    (name, api_path, raw_schema, raw_table, pk_col,
     registered_strategy, watermark, start_param, end_param) = config
    return gia.ingest_table(
        task_id=name,
        api_path=api_path,
        raw_schema=raw_schema,
        raw_table=raw_table,
        pk_col=pk_col,
        # The mirror is the point: an incremental pass cannot see an in-place rewrite.
        strategy=strategy or registered_strategy,
        watermark_col=watermark,
        api_start_param=start_param,
        api_end_param=end_param,
        cut_from=(),
        params={},
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Mirror the source re-derive into the EDW's raw layer "
                    "(run after grocery_retention's source half)")
    parser.add_argument("--json", dest="json_path", default=None,
                        help=f"write the run report here (default {REPORT_DEFAULT})")
    parser.add_argument("--run-id", default=None, help="the DAG run this belongs to")
    parser.add_argument("--dry-run", action="store_true",
                        help="report what would be reloaded, write nothing")
    parser.add_argument("--table", action="append", default=[],
                        help="narrow to one relation (must be in SOURCE_REDERIVE)")
    args = parser.parse_args(argv)

    known = rederived_relations()
    wanted = args.table or known
    unknown = sorted(set(wanted) - set(known))
    if unknown:
        print(f"REFUSED: {', '.join(unknown)} is not a relation the source prune "
              f"re-derives (SOURCE_REDERIVE = {known or 'empty'}). This tool TRUNCATES a "
              f"raw table before it reloads it, and it will not do that for a relation "
              f"nobody re-derived.", file=sys.stderr)
        return 2

    report: dict = {
        "run_id": args.run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dry_run": bool(args.dry_run),
        "relations": [],
    }
    failed = 0
    for relation in wanted:
        entry: dict = {"relation": relation, "covers": []}
        report["relations"].append(entry)
        try:
            count = source_rows(relation)
        except Exception as exc:  # noqa: BLE001 — any failure here means "cannot count"
            entry.update(status="refused",
                         reason=f"cannot count the source ({type(exc).__name__}: {exc})")
            print(f"REFUSED {relation}: cannot count the source ({exc}); a reload would "
                  f"truncate it before finding out what the source will serve",
                  file=sys.stderr)
            failed += 1
            continue
        entry["source_rows"] = count
        if count == 0:
            entry.update(status="refused",
                         reason="the source reports 0 rows; refusing to empty the EDW copy")
            print(f"REFUSED {relation}: the source reports 0 rows, so a full reload would "
                  f"empty the EDW copy and heal nothing", file=sys.stderr)
            failed += 1
            continue
        route = route_of(relation)
        order = read_order(route)
        entry["route"] = route
        entry["covers"] = order[1:]
        if args.dry_run:
            entry.update(status="planned")
            print(f"PLAN {relation}: would reload {count:,} source rows into the EDW "
                  f"(the source prune re-derived this relation), then re-read "
                  f"{', '.join(order[1:]) or 'no parents'} so the child is never ahead "
                  f"of the rows it references")
            continue
        try:
            result = load_route(route, strategy="full")
        except Exception as exc:  # noqa: BLE001 — a failed reload must fail the task
            entry.update(status="failed", reason=f"{type(exc).__name__}: {exc}")
            print(f"FAILED {relation}: {type(exc).__name__}: {exc}", file=sys.stderr)
            failed += 1
            continue
        entry.update(status="refreshed", rows=result,
                     rows_written=(result or {}).get("rows"))
        print(f"MIRRORED {relation}: {count:,} source rows re-read "
              f"({(result or {}).get('rows')} written, pages overlap) — the source prune "
              f"rewrites derived columns in place, which no watermark can see")
        # …then the routes this relation references, child-before-parent, so the mirror
        # cannot leave a child ahead of the parent it points at (the ingest's read
        # order, applied to the one read this tool moves forward by hand).
        parent_rows = []
        for parent in order[1:]:
            try:
                parent_result = load_route(parent)
            except Exception as exc:  # noqa: BLE001
                entry.update(status="failed",
                             reason=f"parent {parent}: {type(exc).__name__}: {exc}")
                print(f"FAILED {relation}: parent route {parent}: "
                      f"{type(exc).__name__}: {exc}", file=sys.stderr)
                failed += 1
                break
            rows = (parent_result or {}).get("rows")
            parent_rows.append({"route": parent, "rows": rows})
            print(f"  covered {parent}: {rows} rows written (its own registry strategy)")
        entry["parents"] = parent_rows

    if args.json_path:
        with open(args.json_path, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, sort_keys=True)
        print(f"report: {args.json_path}")

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
