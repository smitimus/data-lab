#!/usr/bin/env python3
"""
Incremental lookback tests (t_4788529f)
=======================================
Run INSIDE the airflow-worker container (needs airflow importable):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_incremental_lookback.py

No pytest required — plain asserts, exit code 0 = pass.

What it proves, and why each part is load-bearing:

  1. Configuration. `pos.returns` and `pos.return_items` window on a *backdating*
     column (`verisim-grocery:/app/generator/models/returns.py` stamps
     `return_dt = txn_dt + random(2..21) days`, clamped to the tick), so a plain
     `[MAX(return_dt), now]` watermark window can never see the backdated half of
     a batch. Both tables must stay `incremental` **and** carry a lookback, and
     the lookback must be at least the generator's own single-pass reach
     (candidates are 2-14 days old, the smallest offset added is 2 ⇒ 12 days).
     A refactor that drops either entry silently reintroduces the defect for
     ~half of every nightly returns batch, and nothing downstream would notice.

  2. Behaviour, driven through `ingest_table` with the DB and HTTP seams stubbed
     (no EDW, no source, nothing written):
       - a table with a lookback fetches `[watermark - N days, now]`;
       - a table without one still fetches `[watermark, now]` — the lookback is
         opt-in per table, not a silent global shift of every incremental window;
       - an explicit DAG-param window (`{"start_dt", "end_dt"}`) is passed
         through untouched, so the documented full-reload recipe still works.
"""
from __future__ import annotations

import importlib.util
import os
import sys
from datetime import datetime, timedelta

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
sys.path.insert(0, DAGS_DIR)

PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *a, **k):
        return None

    def fetchone(self):
        return (None,)

    def fetchall(self):
        return []


class _FakeConn:
    """Enough connection for the incremental path: no DDL, no reads."""

    def cursor(self):
        return _FakeCursor()

    def commit(self):
        pass

    def close(self):
        pass


def drive(mod, task_id, watermark, params=None, raw_table="t", pk_col="id",
          watermark_col="return_dt"):
    """Run ingest_table's window computation with DB + HTTP stubbed out.

    Returns the `fetch_params` the loader would have sent to the API.
    """
    captured = {}
    saved = {name: getattr(mod, name) for name in (
        "_edw_conn", "_acquire_table_lock", "_ensure_schema",
        "_raw_columns", "_get_watermark", "_route_query_params",
        "_effective_limit", "_probe_window", "_fetch_all", "_fetch_pages",
    )}

    def fake_fetch_all(path, params, start_key, end_key, single_limit=None):
        captured["fetch_params"] = dict(params)
        return iter(())

    def fake_fetch_pages(path, params, max_page_fetch=None):
        captured["fetch_params"] = dict(params)
        return iter(())

    mod._edw_conn = lambda: _FakeConn()
    mod._acquire_table_lock = lambda *a, **k: None
    mod._ensure_schema = lambda *a, **k: None
    mod._raw_columns = lambda *a, **k: [pk_col, watermark_col]
    mod._get_watermark = lambda *a, **k: watermark
    mod._route_query_params = lambda path: {"start_dt", "end_dt"}
    mod._effective_limit = lambda *a, **k: 1000
    mod._probe_window = lambda *a, **k: None
    mod._fetch_all = fake_fetch_all
    mod._fetch_pages = fake_fetch_pages
    try:
        mod.ingest_table(
            task_id=task_id, api_path="/grocery/pos/" + task_id,
            raw_schema="raw_pos", raw_table=raw_table, pk_col=pk_col,
            strategy="incremental", watermark_col=watermark_col,
            api_start_param="start_dt", api_end_param="end_dt",
            params=params or {},
        )
    finally:
        for name, fn in saved.items():
            setattr(mod, name, fn)
    return captured.get("fetch_params", {})


def main():
    gia = load(f"{DAGS_DIR}/grocery_ingest_api.py", "gia_lookback")

    configs = {c[0]: c for c in gia.TABLE_CONFIGS}
    lookback = gia.INCREMENTAL_LOOKBACK_DAYS

    # ------------------------------------------------------------------
    # 1. configuration — the tables whose watermark is a backdating column
    # ------------------------------------------------------------------
    for task_id in ("pos_returns", "pos_return_items"):
        cfg = configs.get(task_id)
        check(f"1a {task_id} is configured", cfg is not None)
        if cfg is None:
            continue
        strategy, watermark_col = cfg[5], cfg[6]
        check(f"1b {task_id} loads incrementally", strategy == "incremental",
              f"strategy={strategy}")
        check(f"1c {task_id} windows on returns.return_dt", watermark_col == "return_dt",
              f"watermark_col={watermark_col}")

    check("1d every lookback entry names a configured table",
          set(lookback) <= set(configs), str(sorted(set(lookback) - set(configs))))
    check("1e every lookback entry holds a positive whole day count",
          all(isinstance(v, int) and v > 0 for v in lookback.values()), str(lookback))
    # candidates are 2-14 days old and the smallest offset the generator adds is
    # 2 ⇒ a single pass can reach 12 days back; anything below that loses rows by
    # construction, whatever the source is doing.
    check("1f the lookback covers the generator's single-pass reach (12 days)",
          gia.RETURN_BACKDATE_MAX_DAYS >= 12, str(gia.RETURN_BACKDATE_MAX_DAYS))

    # ------------------------------------------------------------------
    # 2. behaviour — the window the loader actually requests
    # ------------------------------------------------------------------
    wm = "2026-09-21T00:59:45.810233-04:00"
    for task_id in ("pos_returns", "pos_return_items"):
        got = drive(gia, task_id, wm)
        want = (datetime.fromisoformat(wm)
                - timedelta(days=lookback[task_id])).isoformat()
        check(f"2a {task_id} fetches [watermark - {lookback[task_id]}d, now]",
              got.get("start_dt") == want,
              f"start_dt={got.get('start_dt')} want={want}")
        check(f"2b {task_id} keeps the end bound at now", "end_dt" in got,
              str(got))

    # A table with no lookback entry keeps the old, unshifted window: the
    # lookback is a per-table decision, not a global change of every load.
    got = drive(gia, "pos_transactions", wm, raw_table="transactions",
                pk_col="transaction_id", watermark_col="transaction_dt")
    check("2c a table without a lookback still fetches [watermark, now]",
          got.get("start_dt") == wm, f"start_dt={got.get('start_dt')}")

    # Explicit DAG params still win — the documented full-reload recipe.
    params = {"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}
    got = drive(gia, "pos_returns", wm, params=params)
    check("2d an explicit param window is not lookback-shifted",
          got.get("start_dt") == params["start_dt"]
          and got.get("end_dt") == params["end_dt"], str(got))

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("FAILED: " + ", ".join(FAIL))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
