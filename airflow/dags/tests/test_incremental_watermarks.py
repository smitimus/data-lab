#!/usr/bin/env python3
"""
Incremental watermark tests — the insert clock on the return routes (t_b474c79e)
===============================================================================
Run INSIDE the airflow-worker container (needs airflow importable, and reaches
the source over the shared network for the one live check):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_incremental_watermarks.py

No pytest required — plain asserts, exit code 0 = pass.

Supersedes test_incremental_lookback.py (t_4788529f), which pinned the bounded
21-day reach-back these two tables used while their only window was the
backdated `returns.return_dt`. That window is gone; this file pins what
replaced it and keeps the reach-back mechanism itself honest.

What it proves, and why each part is load-bearing:

  1. Configuration. `pos_returns` and `pos_return_items` watermark on the INSERT
     clock (`created_at`, `DEFAULT NOW()` written by the same statement as the
     row) and window it with `created_after`/`created_before` (verisim `373cbe3`,
     t_5d2e2ab0). A refactor that puts either of them back on a date column, or
     renames a bound, silently reintroduces the defect this replaced: `return_dt`
     is backdated (`return_dt = txn_dt + randint(2, 21)`, clamped), so a window
     anchored at its MAX() cannot see the backdated half of a nightly batch —
     53 of the source's 80 rows in the 2026-09-21T07:08:27Z batch, measured.

  2. No configured table carries a bounded reach-back (`INCREMENTAL_LOOKBACK_DAYS`
     is empty). Any entry is a deliberate, documented heal for a backdating
     watermark, and re-adding one to these two tables would silently re-widen a
     window that is now exact.

  3. Behaviour, driven through `ingest_table` with the DB and HTTP seams stubbed
     (no EDW, no source, nothing written):
       - both tables fetch `[watermark, now]` on their own bound names, with the
         start bound passed through untouched (not shifted);
       - a populated table whose watermark column has not reached the raw table
         yet (the first load after an adoption — `created_at` on return_items)
         falls back to the bounded horizon *and says so at WARNING*;
       - an explicit DAG-param window (`{"start_dt", "end_dt"}`) is passed
         through onto `created_after`/`created_before` — the documented full
         reload, and the one caveat the config comment carries;
       - the reach-back mechanism still shifts a window when a table IS
         registered in `INCREMENTAL_LOOKBACK_DAYS`, so the retained branch is
         proven working rather than dead code.

  4. Live contract (needs the source): the two routes really declare
     `created_after`/`created_before`. FastAPI silently ignores unknown query
     parameters, so a config naming a bound the route does not implement looks
     like a windowed fetch while returning the whole table — the failure mode
     that cost `online_order_items` a run of 43 fake windows.
"""
from __future__ import annotations

import importlib.util
import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
sys.path.insert(0, DAGS_DIR)

SOURCE_URL = os.environ.get("VERISIM_API_URL", "http://verisim-grocery:8000")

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


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


# The bounds the two routes declare in /openapi.json (checked live as check 4).
ROUTE_PARAMS = {"start_dt", "end_dt", "created_after", "created_before"}


def drive(mod, task_id, watermark, params=None, raw_table="t", pk_col="id",
          watermark_col="created_at", start_param="created_after",
          end_param="created_before", raw_cols=None, log_capture=None):
    """Run ingest_table's window computation with the DB + HTTP stubbed out.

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
    # A populated table: the column list is what decides whether the watermark
    # branch (below) or the transition fallback is taken.
    cols = raw_cols if raw_cols is not None else [pk_col, watermark_col]
    mod._raw_columns = lambda *a, **k: list(cols)
    mod._get_watermark = lambda *a, **k: watermark
    mod._route_query_params = lambda path: set(ROUTE_PARAMS)
    mod._effective_limit = lambda *a, **k: 1000
    mod._probe_window = lambda *a, **k: None
    mod._fetch_all = fake_fetch_all
    mod._fetch_pages = fake_fetch_pages
    if log_capture is not None:
        logging.getLogger("gia_watermarks").addHandler(log_capture)
    try:
        mod.ingest_table(
            task_id=task_id, api_path="/grocery/pos/" + task_id,
            raw_schema="raw_pos", raw_table=raw_table, pk_col=pk_col,
            strategy="incremental", watermark_col=watermark_col,
            api_start_param=start_param, api_end_param=end_param,
            params=params or {},
        )
    finally:
        if log_capture is not None:
            logging.getLogger("gia_watermarks").removeHandler(log_capture)
        for name, fn in saved.items():
            setattr(mod, name, fn)
    return captured.get("fetch_params", {})


def main():
    gia = load(f"{DAGS_DIR}/grocery_ingest_api.py", "gia_watermarks")

    configs = {c[0]: c for c in gia.TABLE_CONFIGS}
    lookback = gia.INCREMENTAL_LOOKBACK_DAYS

    # ------------------------------------------------------------------
    # 1. configuration — the two return tables watermark on the insert clock
    # ------------------------------------------------------------------
    want = ("incremental", "created_at", "created_after", "created_before")
    for task_id in ("pos_returns", "pos_return_items"):
        cfg = configs.get(task_id)
        check(f"1a {task_id} is configured", cfg is not None)
        if cfg is None:
            continue
        got = (cfg[5], cfg[6], cfg[7], cfg[8])
        check(f"1b {task_id} is incremental on the insert clock "
              f"(strategy, watermark, bounds) == {want}", got == want, f"got={got}")

    check("1c every registry entry carries a 9-field config",
          all(len(c) == 9 for c in gia.TABLE_CONFIGS))
    check("1d no table is configured `incremental` without a watermark column",
          all(c[6] for c in gia.TABLE_CONFIGS if c[5] == "incremental"))
    check("1e created_at is not a backdating watermark — no entry reaches back "
          "of it", not [t for t, d in lookback.items()
                        if configs.get(t, (None,) * 7)[6] == "created_at"],
          str({t: d for t, d in lookback.items()
               if configs.get(t, (None,) * 7)[6] == "created_at"}))

    # ------------------------------------------------------------------
    # 2. the bounded reach-back mechanism is retained, and unused
    # ------------------------------------------------------------------
    check("2a no configured table carries a lookback", lookback == {}, str(lookback))

    wm = "2026-09-21T00:59:45.810233-04:00"

    # Retained capability: registered under a different table, the branch still
    # shifts the window. Pinned so it cannot rot into dead code unnoticed.
    saved_lookback = gia.INCREMENTAL_LOOKBACK_DAYS
    gia.INCREMENTAL_LOOKBACK_DAYS = {"pos_transactions": 7}
    got = drive(gia, "pos_transactions", wm, raw_table="transactions",
                pk_col="transaction_id", watermark_col="transaction_dt",
                start_param="start_dt", end_param="end_dt")
    want_start = (datetime.fromisoformat(wm) - timedelta(days=7)).isoformat()
    check("2b a registered lookback still fetches [watermark - 7d, now]",
          got.get("start_dt") == want_start,
          f"start_dt={got.get('start_dt')} want={want_start}")
    gia.INCREMENTAL_LOOKBACK_DAYS = saved_lookback

    # ------------------------------------------------------------------
    # 3. behaviour — the window the loader actually requests
    # ------------------------------------------------------------------
    for task_id in ("pos_returns", "pos_return_items"):
        got = drive(gia, task_id, wm)
        check(f"3a {task_id} fetches [watermark, now] on created_after/"
              f"created_before, unshifted",
              got.get("created_after") == wm and "created_before" in got
              and "start_dt" not in got and "end_dt" not in got,
              str(got))
        end = got.get("created_before", "")
        check(f"3b {task_id} keeps the end bound at now",
              end and datetime.fromisoformat(end) > datetime.fromisoformat(wm),
              f"created_before={end}")

    # A populated table whose watermark column has not reached the raw table yet
    # (the first load after an adoption) cannot watermark: it must fall back —
    # visibly — rather than raise UndefinedColumn or load a narrower window.
    cap = _Capture()
    got = drive(gia, "pos_return_items", wm, raw_table="return_items",
                pk_col="return_item_id", raw_cols=["return_item_id", "return_dt"],
                log_capture=cap)
    start = got.get("created_after", "")
    lo = datetime.now(timezone.utc) - timedelta(days=gia.INCREMENTAL_FALLBACK_DAYS + 1)
    hi = datetime.now(timezone.utc) - timedelta(days=gia.INCREMENTAL_FALLBACK_DAYS - 1)
    check("3c a table without the watermark column falls back to the bounded "
          "horizon instead of raising",
          start and lo < datetime.fromisoformat(start) < hi,
          f"created_after={start}")
    warned = [r.getMessage() for r in cap.records if r.levelno >= logging.WARNING]
    check("3d the fallback is announced at WARNING with the column named",
          any("created_at" in m and "watermark" in m for m in warned),
          " | ".join(warned)[:200] or "no warning logged")

    # Explicit DAG params still win — the documented full-reload recipe. They
    # now land on the created_at bounds (the caveat the config comment carries):
    # harmless for 2000->2100, but it is not a return_dt window any more.
    params = {"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}
    got = drive(gia, "pos_returns", wm, params=params)
    check("3e an explicit param window is passed through onto the "
          "created_after/created_before bounds",
          got.get("created_after") == params["start_dt"]
          and got.get("created_before") == params["end_dt"], str(got))

    # ------------------------------------------------------------------
    # 4. live contract — the routes really declare the bounds
    # ------------------------------------------------------------------
    for path in ("/grocery/pos/returns", "/grocery/pos/return-items"):
        try:
            with urllib.request.urlopen(f"{SOURCE_URL}/openapi.json", timeout=15) as r:
                spec = json.load(r)
            names = {p["name"] for p in spec["paths"][path]["get"]["parameters"]}
            check(f"4a {path} declares created_after/created_before",
                  {"created_after", "created_before"} <= names, str(sorted(names)))
            check(f"4b {path} still declares start_dt/end_dt (the return_dt window)",
                  {"start_dt", "end_dt"} <= names, str(sorted(names)))
        except Exception as exc:  # noqa: BLE001 — report, don't crash the suite
            check(f"4a {path} declares created_after/created_before", False,
                  f"{type(exc).__name__}: {exc}")
            check(f"4b {path} still declares start_dt/end_dt (the return_dt window)",
                  False, f"{type(exc).__name__}: {exc}")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("FAILED: " + ", ".join(FAIL))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
