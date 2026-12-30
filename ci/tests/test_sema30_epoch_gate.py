#!/usr/bin/env python3
"""Fixture harness for `assert_store_orders_exclude_dsd_vendor_skus` (SEMA-30).

WHY THIS EXISTS (t_8f8f69c1, verisim t_6dde0c4a). The dbt mirror of SEMA-30 was
scoped to the product's CURRENT vendor-assignment epoch:

    and ( supplier_assigned_at_available = false      -- pre-1.3.23 ingest
       or supplier_assigned_at is null                -- absent epoch
       or order_created_at is null                    -- absent write clock
       or order_created_at >= supplier_assigned_at )

That scope fixes a real false alarm (15,795 Deli lines on test/107, 15,826 on
prod/109, all written BEFORE the 1.3.22 repair re-pointed Deli from the
inactive DSD vendor to the active one), but it is exactly the kind of predicate
that can go inert without anything noticing:

  * on the live slots the scoped test returns 0 rows, which a predicate with no
    teeth also returns;
  * on the CI fixture every vendor is `warehouse`, so the test is vacuous there
    by design (ci/generate_raw_fixture.py).

So the arms are exercised against a FIXED fixture in a throwaway schema, with
the test SQL read from the repo (a shape change in the test file is fixture
drift, exit 2, never a silent pass). The rows pin FOUR things at once:

  * AFTER-ASSIGNMENT TEETH: a wrong-channel order written AFTER the product's
    current assignment must be FLAGGED (I_AFTER);
  * EPOCH EXCLUSION: the same line written BEFORE the assignment is EXCLUDED
    (I_BEFORE) — and it is the ONLY row the epoch comparison excludes, so the
    negative control (that comparison replaced by `true`) must flag it;
  * DEGRADED EPOCH: `supplier_assigned_at_available = false` (the pre-1.3.23
    ingest / gas-station-style raw table with no such column) falls back to the
    UNSCOPED check and still flags the line (I_DEGRADE), rather than letting
    `null >= null` read as green;
  * FAIL CLOSED: a present column with a NULL epoch (I_NULLASSIGN) or a missing
    parent order row (I_ORPHANORDER) is still in scope; a warehouse vendor
    (I_WH) and an INACTIVE dsd vendor (I_INACTIVE) are correctly out of scope;
    and the name-join arm still resolves when supplier_id is NULL (I_NAMEARM).

usage:
    python3 ci/tests/test_sema30_epoch_gate.py                     # psql + PG* env
    python3 ci/tests/test_sema30_epoch_gate.py \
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
TEST_FILE = REPO_ROOT / "airflow/dbt/grocery/tests/assert_store_orders_exclude_dsd_vendor_skus.sql"

SCHEMA = "zz_sema30_gate_tmp"
REF_PATTERN = re.compile(r"ref\(\s*'([^']+)'\s*\)")
REFS = {
    "stg_ordering_store_order_items": f"{SCHEMA}.stg_ordering_store_order_items",
    "stg_ordering_store_orders": f"{SCHEMA}.stg_ordering_store_orders",
    "stg_inv_products": f"{SCHEMA}.stg_inv_products",
    "stg_inv_suppliers": f"{SCHEMA}.stg_inv_suppliers",
}

# item_id -> must the shipped test flag it?
EXPECTED = {
    "I_AFTER": True,        # dsd order written AFTER the assignment: teeth
    "I_BEFORE": False,      # written BEFORE the assignment: epoch exclusion
    "I_DEGRADE": True,      # epoch column unavailable: unscoped fallback
    "I_NULLASSIGN": True,   # column present, epoch NULL: fail closed
    "I_NAMEARM": True,      # supplier_id NULL, name join resolves an active dsd
    "I_ORPHANORDER": True,  # no order row -> created_at NULL: fail closed
    "I_WH": False,          # warehouse vendor
    "I_INACTIVE": False,    # inactive dsd vendor
}

FIXTURE_SQL = f"""
drop schema if exists {SCHEMA} cascade;
create schema {SCHEMA};

create table {SCHEMA}.stg_inv_suppliers (
    supplier_id       text,
    supplier_name     text,
    fulfillment_model text,
    is_active         boolean
);
insert into {SCHEMA}.stg_inv_suppliers values
    ('SUP-DSD',          'DsdCo', 'dsd',       true),
    ('SUP-DSD-INACTIVE', 'DsdOld', 'dsd',      false),
    ('SUP-WH',           'WhCo', 'warehouse', true);

create table {SCHEMA}.stg_inv_products (
    product_id                     text,
    supplier_name                  text,
    supplier_id                    text,
    supplier_id_available          boolean,
    supplier_assigned_at           timestamptz,
    supplier_assigned_at_available boolean
);
insert into {SCHEMA}.stg_inv_products values
    ('P_AFTER',      'DsdCo',  'SUP-DSD',          true,  '2026-12-30 07:15:00-05', true),
    ('P_BEFORE',     'DsdCo',  'SUP-DSD',          true,  '2026-12-30 07:15:00-05', true),
    ('P_DEGRADE',    'DsdCo',  'SUP-DSD',          true,  null,                     false),
    ('P_NULLASSIGN', 'DsdCo',  'SUP-DSD',          true,  null,                     true),
    ('P_NAMEARM',    'DsdCo',  null,               false, '2026-12-30 07:15:00-05', true),
    ('P_WH',         'WhCo',   'SUP-WH',           true,  '2026-12-30 07:15:00-05', true),
    ('P_INACTIVE',   'DsdOld', 'SUP-DSD-INACTIVE', true,  '2026-12-30 07:15:00-05', true);

create table {SCHEMA}.stg_ordering_store_orders (
    order_id   text,
    created_at timestamptz
);
insert into {SCHEMA}.stg_ordering_store_orders values
    ('O_AFTER',      '2026-12-30 08:00:00-05'),
    ('O_BEFORE',     '2026-12-29 12:00:00-05'),
    ('O_DEGRADE',    '2026-12-30 08:00:00-05'),
    ('O_NULLASSIGN', '2026-12-30 08:00:00-05'),
    ('O_NAMEARM',    '2026-12-30 08:00:00-05'),
    ('O_WH',         '2026-12-30 08:00:00-05'),
    ('O_INACTIVE',   '2026-12-30 08:00:00-05');

create table {SCHEMA}.stg_ordering_store_order_items (
    item_id            text,
    order_id           text,
    product_id         text,
    quantity_effective numeric(12,3)
);
insert into {SCHEMA}.stg_ordering_store_order_items values
    ('I_AFTER',       'O_AFTER',      'P_AFTER',      5),
    ('I_BEFORE',      'O_BEFORE',     'P_BEFORE',     5),
    ('I_DEGRADE',     'O_DEGRADE',    'P_DEGRADE',    5),
    ('I_NULLASSIGN',  'O_NULLASSIGN', 'P_NULLASSIGN', 5),
    ('I_NAMEARM',     'O_NAMEARM',    'P_NAMEARM',    5),
    ('I_ORPHANORDER', 'O_MISSING',    'P_AFTER',      5),
    ('I_WH',          'O_WH',         'P_WH',         5),
    ('I_INACTIVE',    'O_INACTIVE',   'P_INACTIVE',   5);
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
        # the same way the elasticity harness does, rather than silently
        # rewriting into invalid SQL.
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
        cmd + ["-X", "-v", "ON_ERROR_STOP=1", "-tA", "-F", "\t", "-f", "-"],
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
        parts = line.split("\t")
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
    print(f"{total - failures}/{total} fixture expectations held")
    if failures:
        print("the SEMA-30 epoch scope no longer behaves as documented", file=sys.stderr)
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
