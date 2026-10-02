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

print("\nALL PARSE-TIME INVARIANTS PASS")