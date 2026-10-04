"""Parse-time check of the ingest registry after the t_959cd040 additions.

Stubs airflow/psycopg2 so grocery_ingest_api imports, then asserts the
module-level invariants that only fire at DAG parse time — which is where a
registry mistake surfaces as a broken DAG rather than a wrong load.
"""
import sys
import types
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]


def stub(name, attrs=()):
    mod = types.ModuleType(name)
    for a in attrs:
        setattr(mod, a, type(a, (), {}))
    sys.modules[name] = mod
    return mod


stub("airflow")
stub("airflow.operators")
stub("airflow.operators.python", ["PythonOperator"])
stub("airflow.utils")
stub("airflow.utils.task_group", ["TaskGroup"])
stub("airflow.models", ["DAG"])


class _StubCtx:
    def __init__(self, *a, **k):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _StubDAG(_StubCtx):
    def __init__(self, *a, **k):
        self.task_id = k.get("dag_id", "stub")
        self.tasks = []


class _StubTaskGroup(_StubCtx):
    def __enter__(self):
        return self


class _StubMRO:
    """`>>` between operators is a no-op — the real chain is asserted elsewhere."""

    def __rshift__(self, other):
        return self

    def __rrshift__(self, other):
        return self


class _StubOp(_StubCtx, _StubMRO):
    def __init__(self, *a, **k):
        self.task_id = k.get("task_id", "stub")


sys.modules["airflow"].DAG = _StubDAG  # type: ignore[attr-defined]
sys.modules["airflow.utils.task_group"].TaskGroup = _StubTaskGroup  # type: ignore[attr-defined]
sys.modules["airflow.operators.python"].PythonOperator = _StubOp  # type: ignore[attr-defined]
stub("psycopg2")
stub("psycopg2.extras", ["execute_batch"])
stub("requests", ["RequestException"])
sys.modules["requests"].get = lambda *a, **k: None  # type: ignore[attr-defined]
sys.modules["requests"].RequestException = Exception  # type: ignore[attr-defined]
sys.path.insert(0, str(DAGS))

import importlib.util

spec = importlib.util.spec_from_file_location(
    "grocery_ingest_api", DAGS / "grocery_ingest_api.py")
assert spec is not None and spec.loader is not None
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

cfg = {c[0]: c for c in gia.TABLE_CONFIGS}
print(f"TABLE_CONFIGS: {len(gia.TABLE_CONFIGS)} entries")
assert len(cfg) == len(gia.TABLE_CONFIGS), "duplicate task_id in TABLE_CONFIGS"

# 1. every table is mapped to a source relation
assert set(cfg) == set(gia.SOURCE_RELATIONS), (
    set(cfg) ^ set(gia.SOURCE_RELATIONS))

# 2. REFERENCING_ROUTES names only declared routes
for child, parent in gia.REFERENCING_ROUTES:
    assert child in cfg, f"unknown child {child}"
    assert parent in cfg, f"unknown parent {parent}"

# 3. composite key support
for tid, (_t, _p, _rs, _rt, pk, *_rest) in cfg.items():
    keys = gia._pk_cols(pk)
    assert keys, tid
print("inv_sku_demand_daily pk ->", gia._pk_cols(cfg["inv_sku_demand_daily"][4]))
print("inv_stockout_events pk   ->", gia._pk_cols(cfg["inv_stockout_events"][4]))

# 4. every lookback-registered table has a source insert clock
assert set(gia.INCREMENTAL_LOOKBACK_DAYS) <= set(gia.BACKDATING_SOURCE_CLOCKS)

# 5. the new tables are windowed (they must be: event_dt/demand_date backdate)
for tid in ("inv_stockout_events", "inv_sku_demand_daily"):
    _t, _p, _rs, _rt, _pk, strategy, wm, sp, ep = cfg[tid]
    assert strategy == "incremental", (tid, strategy)
    assert sp and ep, (tid, sp, ep)
    assert wm in ("event_dt", "demand_date"), (tid, wm)
    # `_fmt_param` truncates to YYYY-MM-DD ONLY for `*_date` params. That split
    # is load-bearing and is what the two routes need: sku_demand_daily takes
    # `start_date`/`end_date` (FastAPI `date`, so an ISO timestamp is a 422),
    # stockout_events takes `start_dt`/`end_dt` (`datetime`, so a bare date
    # would drop the time-of-day part of the bound).
    truncates = gia._fmt_param("2026-01-01T00:00:00+00:00", sp) == "2026-01-01"
    assert truncates == sp.endswith("_date"), (tid, sp)
    assert sp.split("_")[0] == "start" and ep.split("_")[0] == "end", (tid, sp, ep)
print("window params format correctly for both new routes")

# 6. _row_key distinguishes composite keys (no separator collision)
sep = "\u241f"
r1 = {"location_id": "L1", "product_id": "P1", "demand_date": "2026-01-01"}
r2 = {"location_id": "L1", "product_id": "P1", "demand_date": "2026-01-02"}
r3 = {"location_id": "L1P1", "product_id": "2026-01-01", "demand_date": "x"}
k = cfg["inv_sku_demand_daily"][4]
assert gia._row_key(r1, k) != gia._row_key(r2, k)
assert gia._row_key(r1, k) != gia._row_key(r3, k), "composite key can collide"
print("_row_key distinct-key collision check OK")

# 7. a single-column key still behaves exactly as before
assert gia._row_key({"id": "abc"}, "id") == "abc"
print("_row_key single-column back-compat OK")

# ---------------------------------------------------------------------------
# 8. the customer dimension (verisim t_2ffb43a0)
# ---------------------------------------------------------------------------
# pos.customers is a ROOT the loyalty cards reference, and the direction is the
# thing this card's read order gets wrong. `child >> parent` in the DAG body
# means the child reads FIRST, so the declared edge ("pos_loyalty_members",
# "pos_customers") means the cards read BEFORE the dimension. Asserted from both
# ends rather than trusting the comment next to the edge, because the intuitive
# reading of "root" is the opposite of what the wiring does.

kids = {c for c, _p in gia.REFERENCING_ROUTES}
parents = {p for _c, p in gia.REFERENCING_ROUTES}

# 8a the dimension references nothing, so it is never a child
assert "pos_customers" not in kids, (
    f"pos_customers appears as a child in {[e for e in gia.REFERENCING_ROUTES if e[0] == 'pos_customers']}"
    f" — it references no other route's table, so nothing may be read after it")

# 8b ...and the cards read before it, which is the edge that makes the
#     household assertions assertable
customer_edges = [e for e in gia.REFERENCING_ROUTES if "pos_customers" in e]
assert customer_edges == [("pos_loyalty_members", "pos_customers")], (
    f"expected exactly the cards->customers edge, got {customer_edges}")

# 8c the route is a whole-table load with no window: household attributes are
#     STATE, so an incremental load would never re-read a re-drawn segment
_t, path, _rs, _rt, pk, strategy, wm, sp, ep = cfg["pos_customers"]
assert strategy == "full" and (wm, sp, ep) == (None, None, None), (
    f"pos_customers must be a windowless full load, got {strategy} {(wm, sp, ep)}")
assert path == "/grocery/pos/customers", path
assert gia._pk_cols(pk) == ["customer_id"], pk
print(f"pos_customers: {path} -> full load, pk={gia._pk_cols(pk)}, "
      f"read after its cards")

# 8d the route is FLAGGED, and the flag name is the one verisim actually sends.
#     Unflagged, a `full` load truncates the raw table and then loads an empty
#     body — so a slot whose source predates the card silently loses a good
#     dimension and every downstream reader sees an empty one as a real answer.
flags = gia.DEGRADING_PAYLOAD_FLAGS
assert flags.get("pos_customers") == "customers_dimension_present", (
    f"pos_customers must read the customers_dimension_present flag, "
    f"got {flags.get('pos_customers')!r}")

# 8e a flag with no configured route is dead config that will silently stop
#     protecting the day someone renames a route
for tid in flags:
    assert tid in cfg, f"DEGRADING_PAYLOAD_FLAGS names unknown route {tid}"

# 8f the guard must run BEFORE the truncate. Ordering, not presence, is the
#     whole point: `full` empties the table first and discovers what the source
#     serves afterwards, by which time the damage is done.
import inspect
src = inspect.getsource(gia.ingest_table)
full_branch = src.split('if strategy == "full":', 1)[1]
truncate_at = full_branch.find("TRUNCATE")
guard_at = full_branch.find("_assert_payload_present")
assert guard_at != -1, "the full branch does not call _assert_payload_present"
assert guard_at < truncate_at, (
    "_assert_payload_present runs AFTER the truncate — the guard is too late, "
    "the good dimension is already gone")
print("the full branch reads the payload flag before it truncates")

# 8g ...and it is also called on the incremental branch, where the window it
#     computes would otherwise return nothing and report success
inc_branch = src.split("else:  # incremental", 1)[1]
assert "_assert_payload_present" in inc_branch, (
    "the incremental branch does not call _assert_payload_present — a window "
    "over an absent relation looks exactly like an empty window")
print("the incremental branch reads the payload flag too")

# 8h the two guards answer DIFFERENT questions, and a route may legitimately
#     carry both — the two t_959cd040 routes do. The degradation guard asks
#     "does this relation exist at all"; the reach guard asks "can a row be
#     backdated below my watermark". A row set can be absent AND backdating, and
#     the two fixes are independent.
#
#     What is NOT legitimate is `pos_customers` carrying a reach: it is a `full`
#     load, so INCREMENTAL_LOOKBACK_DAYS would have no watermark to reach back
#     from and `_assert_no_stranded_rows` would never fire. 8c already pins the
#     strategy; this states the consequence, because registering a reach for a
#     full load is the config mistake that silently disables a guard.
assert "pos_customers" not in gia.INCREMENTAL_LOOKBACK_DAYS, (
    "pos_customers is a full load — a reach registration would have no "
    "watermark to reach back from and would silently do nothing")
# ...and the reverse: a flagged route must not be one that 404s. The two classes are
# guarded in different places, and mixing them up means one of them is unguarded.
# pos_customers answers 200 (it degrades, it does not 404), so it needs the in-load
# guard; the six vendor routes 404, so the readiness gate classifies them (t_8a8b798e).
#
# WHAT CHANGED WITH t_8a8b798e, because this comment used to be the card's own false
# premise. It said "a route that 404s is already blocked by verisim_readiness and
# needs no in-load payload guard". That was true while the gate hard-failed on every
# 404, and false in the way that mattered: the gate then had NO tolerance, so those
# six wedged the whole pipeline. The gate now warns on a 404 whose staging model
# degrades. The separation of duties below is unchanged and still correct — a
# flag belongs on a route that 200s-with-a-flag, not on one that 404s — but the
# REASON moved from "the gate blocks it anyway" to "the gate classifies it by its
# staging model, and this tool's flags are the load-side half".
four_xx_absent = {"inv_suppliers", "inv_supplier_delivery_schedules",
                  "inv_short_ship_events", "inv_supplier_credit_memos",
                  "inv_dsd_deliveries", "inv_dsd_delivery_items"}
assert set(flags) & four_xx_absent == set(), (
    "a route that 404s carries no degrading payload flag to read, so a flag on it "
    "can never fire; the flagged set should be the degrading-200 routes")
print(f"flagged routes {sorted(flags)} are the 200-degrading ones; "
      f"the 404 routes are the readiness gate's classification, not this tool's")

print("\nALL PARSE-TIME INVARIANTS PASS")