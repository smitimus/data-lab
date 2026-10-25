#!/usr/bin/env python3
"""Is a back-dated row reachable? — the reach guard, driven on a live slot.

t_64da90fb. `raw_timeclock.events` is loaded with a cursor on `event_dt` (business
time), so a row the source writes below that cursor is invisible to every later
window unless the table carries a reach-back (`INCREMENTAL_LOOKBACK_DAYS`). That
reach is a bounded heal, so the residue it cannot take is guarded by
`_assert_no_stranded_rows` — this probe is how you see that guard's verdict on a
slot, read-only, without waiting for a load to fail.

Runs INSIDE the airflow-worker container (the DAG is imported from
`/opt/airflow/dags`, so it reads whatever revision is deployed there):

    docker exec airflow-worker python /opt/airflow/dags/../e2e-testing/... # not mounted
    docker cp probe-reach-guard.py airflow-worker:/tmp/ && \
      docker exec airflow-worker python /tmp/probe-reach-guard.py

It reports, for the registered table:

  * the raw watermark, the raw and source row counts, and the delta;
  * the guard's verdict at the SHIPPED reach (silent = nothing raw is short of
    below the reach);
  * the guard's verdict at a 1-day reach, which is what makes the check a
    measurement rather than an assertion: if the source holds a back-dated row
    below that hypothetical reach, the guard FIRES and names it. That is exactly
    the row a 365-day reach takes and a 1-day reach cannot.

Nothing is written: it reads the source's relation and the raw table.
"""
from __future__ import annotations

import importlib.util
import sys
from datetime import datetime, timedelta, timezone

DAG_PATH = "/opt/airflow/dags/grocery_ingest_api.py"
# Which registered table to probe. Default is the original one; the reach is
# carried by three tables (timeclock_events, inv_stockout_events,
# inv_sku_demand_daily — the three vendor inventory feeds left it in t_70051ceb
# when their routes gained created_after/created_before), so name the one you
# mean:
#     python /tmp/probe-reach-guard.py inv_sku_demand_daily
DEFAULT_TASK_ID = "timeclock_events"
TASK_ID = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_TASK_ID

spec = importlib.util.spec_from_file_location("gia_reach_probe", DAG_PATH)
assert spec is not None and spec.loader is not None, f"cannot load {DAG_PATH}"
gia = importlib.util.module_from_spec(spec)
sys.modules["gia_reach_probe"] = gia
spec.loader.exec_module(gia)

cfg = {c[0]: c for c in gia.TABLE_CONFIGS}[TASK_ID]
(_tid, _path, raw_schema, raw_table, pk_col, _strategy, wm_col, _a, _b) = cfg
relation = gia.SOURCE_RELATIONS[TASK_ID]
clock = gia.BACKDATING_SOURCE_CLOCKS[TASK_ID]
reach = gia.INCREMENTAL_LOOKBACK_DAYS[TASK_ID]
# The clock the reach was SUBTRACTED on = the clock a stranded row sits below.
# Not the watermark column in general: on the vendor feeds the watermark is
# created_at and the window is cut on delivery_date/event_dt (t_bfe3692b), so a
# probe that measured the watermark clock would report "silent" over rows no
# window can carry.
window_clock = gia.REACH_WINDOW_CLOCKS[TASK_ID]

edw = gia._edw_conn()
try:
    with edw.cursor() as cur:
        cur.execute(f'SELECT count(*), max("{wm_col}") FROM "{raw_schema}"."{raw_table}"')
        raw_n, wm = cur.fetchone()
    wm_dt = wm if isinstance(wm, datetime) else datetime.fromisoformat(str(wm))
    if wm_dt.tzinfo is None:
        wm_dt = wm_dt.replace(tzinfo=timezone.utc)

    src = gia._source_conn()
    try:
        with src.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {relation}")
            src_n = cur.fetchone()[0]
    finally:
        src.close()

    print(f"{TASK_ID}: raw {raw_n} rows / watermark {wm_dt.isoformat()} · "
          f"source {src_n} rows · delta {src_n - raw_n}")
    print(f"shipped reach: {reach}d on {window_clock[1]} (source: "
          f"{window_clock[0]}), so the window starts at "
          f"{(wm_dt - timedelta(days=reach)).isoformat()}")

    now_iso = datetime.now(timezone.utc).isoformat()
    for label, days in ((f"shipped reach {reach}d", reach),
                        ("hypothetical 1-day reach", 1)):
        start = (wm_dt - timedelta(days=days)).isoformat()
        try:
            gia._assert_no_stranded_rows(TASK_ID, relation, clock, edw,
                                         raw_schema, raw_table, pk_col,
                                         wm_col, start, now_iso,
                                         window_clock=window_clock)
            print(f"[{label}] silent — window start {start}")
        except Exception as exc:  # noqa: BLE001 — the verdict is the point
            print(f"[{label}] FIRED — window start {start}")
            print(f"    {type(exc).__name__}: {exc}")
finally:
    edw.close()
