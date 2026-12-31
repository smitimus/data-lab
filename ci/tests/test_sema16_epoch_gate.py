#!/usr/bin/env python3
"""Fixture harness for `assert_short_ship_channel_matches_vendor_model` (SEMA-16).

WHY THIS EXISTS (t_1841b946, verisim t_d51fc2ca). The dbt mirror of SEMA-16 is
scoped to the ORIGINATING store order's vendor-assignment epoch:

    and ( supplier_assigned_at_available = false                     -- pre-1.3.23 ingest
       or supplier_assigned_at is null                               -- absent epoch
       or coalesce(so.created_at, se.created_at) is null            -- absent clocks
       or coalesce(so.created_at, se.created_at) >= supplier_assigned_at )

That scope fixes a real false alarm (411 Deli `receiving` short-ships on
test/107, 246 on prod/109, taken from pre-epoch warehouse store orders written
2026-12-30 00:00 .. 00:59 for the 07:15 / 07:20 assignment), but it is exactly
the kind of predicate that can go inert without anything noticing:

  * on the live slots the scoped test returns 0 rows, which a predicate with no
    teeth also returns;
  * on the CI fixture `raw_inv.short_ship_events` is empty, so the test is
    vacuous there by design (ci/generate_raw_fixture.py).

So the arms are exercised against a FIXED fixture in a throwaway schema, with
the test SQL read from the repo (a shape change in the test file is fixture
drift, exit 2, never a silent pass). The rows pin SIX things at once:

  * CHANNEL TEETH, BOTH ARMS: a `receiving` short against an active-DSD vendor
    whose originating store order was written AFTER the product's current
    assignment must be FLAGGED (S_RECV_AFTER); a `dsd_delivery` short against a
    warehouse vendor written after it is FLAGGED on its own write clock
    (S_DSD_AFTER) — it has no fulfillment parent, so a test that INNER JOINed
    the parent would silently drop that whole arm;
  * EPOCH EXCLUSION THROUGH THE PARENT: the same receiving shape whose store
    order was written BEFORE the assignment is EXCLUDED (S_RECV_BEFORE) even
    though the short-ship's own `created_at` (the dock write instant) is AFTER
    it — the Deli history class, and the ONLY row an own-clock-only scope
    would leak. A `dsd_delivery` short written BEFORE the assignment is EXCLUDED
    on its own clock (S_DSD_BEFORE);
  * DEGRADED EPOCH: `supplier_assigned_at_available = false` (the pre-1.3.23
    ingest / raw table with no such column) falls back to the UNSCOPED check and
    still flags the row (S_DEGRADE), rather than letting `null >= null` read as
    green;
  * FAIL CLOSED: a present column with a NULL epoch (S_NULLASSIGN) or a missing
    store-order parent row (S_ORPHANPARENT: coalesce falls back to the
    short-ship's own clock, which is after) stays in scope;
  * CORRECT CHANNEL: a `receiving` short against a warehouse vendor
    (S_CORRECT_WH) and a `dsd_delivery` short against a DSD vendor
    (S_CORRECT_DSD) are out of scope;
  * COMPLETED DAYS ONLY: a wrong-channel row whose `event_dt` is TODAY
    (S_TODAY) is EXCLUDED — the source's `event_dt::date < CURRENT_DATE` rule.

usage:
    python3 ci/tests/test_sema16_epoch_gate.py                     # psql + PG* env
    python3 ci/tests/test_sema16_epoch_gate.py \
        --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery'

Exit codes: 0 every arm behaved · 1 an arm behaved differently · 2 fixture
    drift / unreachable database (never reported as a pass).
"""

from __future__ import annotations

import argparse
import re
import shlex
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TEST_FILE = REPO_ROOT / "airflow/dbt/grocery/tests/assert_short_ship_channel_matches_vendor_model.sql"

SCHEMA = "zz_sema16_gate_tmp"
REF_PATTERN = re.compile(r"ref\(\s*'([^']+)'\s*\)")
REFS = {
    "stg_inv_short_ship_events": f"{SCHEMA}.stg_inv_short_ship_events",
    "stg_inv_suppliers": f"{SCHEMA}.stg_inv_suppliers",
    "stg_inv_products": f"{SCHEMA}.stg_inv_products",
    "stg_fulfillment_orders": f"{SCHEMA}.stg_fulfillment_orders",
    "stg_ordering_store_orders": f"{SCHEMA}.stg_ordering_store_orders",
}

# short_ship_id -> must the shipped test flag it?
EXPECTED = {
    "S_RECV_AFTER": True,      # receiving vs dsd, order written AFTER the assignment: teeth
    "S_DSD_AFTER": True,       # dsd_delivery vs warehouse, own clock AFTER: teeth, parentless
    "S_RECV_BEFORE": False,    # order BEFORE the assignment (own dock clock after): epoch exclusion
    "S_DSD_BEFORE": False,     # dsd_delivery own clock BEFORE the assignment: epoch exclusion
    "S_DEGRADE": True,         # epoch column unavailable: unscoped fallback
    "S_NULLASSIGN": True,      # column present, epoch NULL: fail closed
    "S_ORPHANPARENT": True,    # no store-order row: own clock (after) is used, fail closed
    "S_CORRECT_WH": False,     # warehouse vendor, receiving: correct channel
    "S_CORRECT_DSD": False,    # dsd vendor, dsd_delivery: correct channel
    "S_TODAY": False,          # wrong channel but event_dt is TODAY: completed days only
}

FIXTURE_SQL = f"""
drop schema if exists {SCHEMA} cascade;
create schema {SCHEMA};

create table {SCHEMA}.stg_inv_suppliers (
    supplier_id       text,
    fulfillment_model text
);
insert into {SCHEMA}.stg_inv_suppliers values
    ('SUP-DSD', 'dsd'),
    ('SUP-WH',  'warehouse');

create table {SCHEMA}.stg_inv_products (
    product_id                     text,
    supplier_assigned_at           timestamptz,
    supplier_assigned_at_available boolean
);
insert into {SCHEMA}.stg_inv_products values
    ('P_DSD',        '2026-12-30 07:15:00-05', true),
    ('P_WH',         '2026-12-30 07:15:00-05', true),
    ('P_DEGRADE',    null,                     false),
    ('P_NULLASSIGN', null,                     true);

create table {SCHEMA}.stg_fulfillment_orders (
    fulfillment_id text,
    store_order_id text
);
insert into {SCHEMA}.stg_fulfillment_orders values
    ('FO_AFTER',      'O_AFTER'),
    ('FO_BEFORE',     'O_BEFORE'),
    ('FO_DEGRADE',    'O_DEGRADE'),
    ('FO_NULLASSIGN', 'O_NULLASSIGN');

create table {SCHEMA}.stg_ordering_store_orders (
    order_id   text,
    created_at timestamptz
);
insert into {SCHEMA}.stg_ordering_store_orders values
    ('O_AFTER',      '2026-12-30 08:00:00-05'),
    ('O_BEFORE',     '2026-12-29 12:00:00-05'),
    ('O_DEGRADE',    '2026-12-30 08:00:00-05'),
    ('O_NULLASSIGN', '2026-12-30 08:00:00-05');

create table {SCHEMA}.stg_inv_short_ship_events (
    short_ship_id   text,
    supplier_id     text,
    product_id      text,
    detected_source text,
    fulfillment_id  text,
    created_at      timestamptz,
    event_dt        timestamptz
);
insert into {SCHEMA}.stg_inv_short_ship_events values
    ('S_RECV_AFTER',   'SUP-DSD', 'P_DSD',        'receiving',    'FO_AFTER',      '2026-12-30 20:35:00-05', '2026-12-30 12:00:00-05'),
    ('S_DSD_AFTER',    'SUP-WH',  'P_WH',         'dsd_delivery', null,            '2026-12-30 20:40:00-05', '2026-12-30 12:00:00-05'),
    ('S_RECV_BEFORE',  'SUP-DSD', 'P_DSD',        'receiving',    'FO_BEFORE',     '2026-12-30 20:36:00-05', '2026-12-30 12:00:00-05'),
    ('S_DSD_BEFORE',   'SUP-WH',  'P_WH',         'dsd_delivery', null,            '2026-12-29 12:30:00-05', '2026-12-29 12:00:00-05'),
    ('S_DEGRADE',      'SUP-DSD', 'P_DEGRADE',    'receiving',    'FO_DEGRADE',    '2026-12-30 20:41:00-05', '2026-12-30 12:00:00-05'),
    ('S_NULLASSIGN',   'SUP-DSD', 'P_NULLASSIGN', 'receiving',    'FO_NULLASSIGN', '2026-12-30 20:42:00-05', '2026-12-30 12:00:00-05'),
    ('S_ORPHANPARENT', 'SUP-DSD', 'P_DSD',        'receiving',    'FO_MISSING',    '2026-12-30 20:43:00-05', '2026-12-30 12:00:00-05'),
    ('S_CORRECT_WH',   'SUP-WH',  'P_WH',         'receiving',    'FO_AFTER',      '2026-12-30 20:44:00-05', '2026-12-30 12:00:00-05'),
    ('S_CORRECT_DSD',  'SUP-DSD', 'P_DSD',        'dsd_delivery', null,            '2026-12-30 20:45:00-05', '2026-12-30 12:00:00-05'),
    ('S_TODAY',        'SUP-DSD', 'P_DSD',        'receiving',    'FO_AFTER',      (current_date + time '09:00')::timestamptz, (current_date + time '12:00')::timestamptz);
"""


class Drift(Exception):
    pass


def render_test_sql() -> str:
    """The singular test, Jinja resolved against the fixture schema.

    Deliberately strict: a new ref, or any Jinja left in the file, is fixture
    drift and stops the run, because the alternative is a harness quietly
    testing something other than what dbt runs.
    """
    text = TEST_FILE.read_text()
    m = re.search(r"\{\{\s*config\(", text)
    if m:
        # Our test does not use a config block today; strip one if it appears,
        # the same way the SEMA-30 harness does, rather than silently rewriting
        # into invalid SQL.
        end = text.find("}}", m.start())
        if end < 0:
            raise Drift("unterminated {{ config(...) }} block")
        text = text[:m.start()] + text[end + 2:]

    seen = set(REF_PATTERN.findall(text))
    unknown = seen - REFS.keys()
    if not seen:
        raise Drift("the test no longer refs any model this harness knows")
    if unknown:
        raise Drift(f"unknown ref(s) in the test: {sorted(unknown)}")
    for name, target in REFS.items():
        text = re.sub(
            r"\{\{\s*ref\(\s*'" + re.escape(name) + r"'\s*\)\s*\}\}", target, text
        )

    leftovers = re.findall(r"\{\{.*?\}\}|\{%.*?%\}", text, flags=re.S)
    if leftovers:
        raise Drift(f"unresolved Jinja left in the rendered test: {leftovers}")
    for target in REFS.values():
        if target not in text:
            raise Drift(f"a ref did not render: {target}")
    return text


def psql(cmd: list[str], sql: str) -> str:
    proc = subprocess.run(
        cmd + ["-X", "-v", "ON_ERROR_STOP=1", "-tA", "-F", ",", "-f", "-"],
        input=sql,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"psql failed (rc={proc.returncode}):\n"
            f"{proc.stderr.strip() or proc.stdout.strip()}"
        )
    return proc.stdout


def run(psql_cmd: str) -> int:
    cmd = shlex.split(psql_cmd)
    try:
        sql = render_test_sql()
    except Drift as exc:
        print(f"FIXTURE DRIFT: {exc}", file=sys.stderr)
        return 2

    try:
        psql(cmd, FIXTURE_SQL)
    except RuntimeError as exc:
        print(f"could not build the fixture: {exc}", file=sys.stderr)
        return 2

    try:
        out = psql(cmd, sql)
    except RuntimeError as exc:
        print(f"the rendered test SQL did not run: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            psql(cmd, f"drop schema if exists {SCHEMA} cascade;")
        except RuntimeError:
            print(f"warning: could not drop {SCHEMA}", file=sys.stderr)

    flagged: set[str] = set()
    for line in out.splitlines():
        if not line.strip():
            continue
        parts = line.split(",")
        if len(parts) < 3:
            print(f"unparseable result row: {line!r}", file=sys.stderr)
            return 1
        flagged.add(parts[0])

    failures = 0
    for item, want in EXPECTED.items():
        got = item in flagged
        label = "flagged" if want else "excluded"
        if got == want:
            print(f"  ok   {item}: {label}")
        else:
            failures += 1
            print(f"  BAD  {item}: want {label}, got {'flagged' if got else 'excluded'}")

    extra = flagged - set(EXPECTED)
    if extra:
        failures += 1
        print(f"  BAD  unexpected item(s) flagged: {sorted(extra)}")

    total = len(EXPECTED)
    print(f"{total - failures}/{total} fixture expectations held "
          f"({len(flagged)} flagged / {total} rows)")
    if failures:
        print("the SEMA-16 epoch scope or channel rule no longer behaves as "
              "documented", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    global TEST_FILE
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument(
        "--psql-cmd",
        default="psql",
        help="psql invocation to reuse (default: 'psql' with PG* env vars)",
    )
    ap.add_argument(
        "--file",
        default=str(TEST_FILE),
        help="singular test to exercise (default: the repo's)",
    )
    args = ap.parse_args()
    TEST_FILE = Path(args.file).resolve()
    if not TEST_FILE.is_file():
        print(f"no such test file: {TEST_FILE}", file=sys.stderr)
        return 2
    return run(args.psql_cmd)


if __name__ == "__main__":
    raise SystemExit(main())
