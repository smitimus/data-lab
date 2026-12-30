#!/usr/bin/env python3
"""
test_support_ingest_transition.py — the two uncomputable-watermark states
=========================================================================

`support_ingest_api.ingest_table` computes a delta's lower bound from
`MAX(<clock>)` in the raw table. Two data states make that bound uncomputable, and
both are TRANSITIONS rather than errors:

  1. the clock COLUMN is absent — the table was loaded before the source served
     it, so `_detect_schema_drift` is about to ALTER it in;
  2. the clock column is PRESENT and every loaded row is NULL — the table was
     loaded by a build whose route did not serve the clock, then promoted to
     `incremental`, and every pre-promotion row kept its typed NULL.

State 2 used to raise, which is unhealable: the delta branch is the only branch an
incremental table takes, so no incremental route could load. Measured on dev CT106
on 2026-12-07, the first run of `support_ingest_api` on that slot
(`manual_t_e2095aa8_ingest`): five of the incremental routes failed on both
attempts (`raw_support.tickets holds rows but MAX(created_at) is NULL`),
`chat_sessions` was upstream_failed at try 0 behind `chat_messages` and never ran,
and `verify_raw_vs_source` ran and failed on its own results.

What is asserted here, and why each part is load-bearing:

* **The branch TAKEN, not the message.** `result["delta"] is False`, the table is
  deleted before the read, and the pager is called with NO `created_after` /
  `updated_after` in its params. A warning with a delta under it would be the
  exact defect the card rules out — "must not silently delta from the beginning
  of time" — because an absent lower bound is an unbounded read reported as a
  delta.
* **The next run deltas.** After the whole-table read the clock is populated, so
  the same configuration must take the two-pass delta branch with the watermarks
  it just read. That is the self-heal the card asks for.
* **The warning names the state.** Row count and clock, so an operator reading a
  green-but-slow run knows whether they are looking at a pre-promotion table
  (rows, every value NULL) or an empty one (a first load).
* **The missing-column arm still works**, and still takes the same branch — the
  two states must not diverge.
* **The reported read `cut` is the instant the route's reads ENDED, not its task
  start** (t_b3f4b7b8). `support_tickets` windows to `max(cut_from children)` and
  both its providers are `full` routes whose page 1 runs a `COUNT(*)` over ~3.5M
  rows first (~20 s), so a cut of the task start preceded the rows page 1 landed;
  a ticket written in that gap was excluded from the parent while the child's
  page carried its actions — 2 orphan `raw_support.ticket_actions` rows and a red
  `relationships` staging test. The tests below pin the ordering with a slow page
  (the cut must FOLLOW the page it landed), pin it against a two-page walk (the
  cut must follow the LAST page, not only the first), and pin the consuming half
  (a parent's window end IS its children's reported cut).

No database, no API, no airflow: the module is exec'd with airflow/psycopg2/
requests/pipeline_dag/edw stubbed, exactly as `test_support_ingest_contract.py`
does, and `ingest_table` is then driven against a scripted connection. Plain
asserts with a `__main__` runner (there is no pytest in this stack):

    python3 airflow/dags/tests/test_support_ingest_transition.py [dags_dir]

The optional argument is the dags directory to load, which is how the teeth are
proved: point it at a doctored COPY of the tree with this fix removed and the
state-2 cases must fail (the run raises instead of taking the full read).
"""
from __future__ import annotations

import json
import logging
import pathlib
import re
import sys
import time
import types
from datetime import datetime, timezone

DAGS = pathlib.Path(__file__).resolve().parent.parent

ROWS = [
    {"id": "T1", "created_at": "2026-12-01T10:00:00+00:00",
     "updated_at": "2026-12-02T10:00:00+00:00"},
    {"id": "T2", "created_at": "2026-12-01T11:00:00+00:00",
     "updated_at": "2026-12-02T11:00:00+00:00"},
]


# ── the module, with every runtime seam stubbed ─────────────────────────────

def load(dags_dir=None, name="si_transition"):
    """Exec support_ingest_api with airflow/psycopg2/requests/pipeline_dag/edw stubbed."""
    path = pathlib.Path(dags_dir or DAGS) / "support_ingest_api.py"
    src = path.read_text()

    class _Op:
        def __init__(self, *a, **kw):
            self.__dict__.update(kw)

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    class _TaskGroup:
        def __init__(self, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _OpList(list):
        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    # The DAG body ends with `ingest_tasks >> verify`; a plain list cannot carry
    # `>>`. One named textual rewrite, asserted so a rename fails loudly here.
    _TASKS_INIT = "    ingest_tasks = []"
    assert _TASKS_INIT in src, (
        "support_ingest_api.py no longer contains `ingest_tasks = []` — this "
        "loader rewrites that initialiser to stub Airflow's `>>`")
    src = src.replace(_TASKS_INIT, "    ingest_tasks = _OpList()")

    pkg = types.ModuleType("airflow")
    pkg.__path__ = []
    ops = types.ModuleType("airflow.operators")
    ops.__path__ = []
    py = types.ModuleType("airflow.operators.python")
    py.PythonOperator = _Op
    utils = types.ModuleType("airflow.utils")
    utils.__path__ = []
    tg = types.ModuleType("airflow.utils.task_group")
    tg.TaskGroup = _TaskGroup
    for n, m in (("airflow", pkg), ("airflow.operators", ops),
                 ("airflow.operators.python", py),
                 ("airflow.utils", utils), ("airflow.utils.task_group", tg)):
        sys.modules[n] = m

    pd = types.ModuleType("pipeline_dag")

    class _Dag:
        tasks = []

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    pd.build_dag = lambda *a, **kw: _Dag()
    sys.modules["pipeline_dag"] = pd

    pa = types.ModuleType("pipeline_alerts")
    pa.alert_on_failure = lambda *a, **kw: None
    sys.modules["pipeline_alerts"] = pa

    psy = types.ModuleType("psycopg2")
    psy.Error = type("_Err", (Exception,), {})
    psy.extras = types.SimpleNamespace(execute_batch=lambda *a, **kw: None)
    sys.modules["psycopg2"] = psy
    sys.modules["psycopg2.extras"] = psy.extras

    rq = types.ModuleType("requests")
    rq.get = lambda *a, **kw: None
    rq.RequestException = Exception
    sys.modules["requests"] = rq

    edw = types.ModuleType("edw")
    edw.connect = lambda *a, **kw: None
    sys.modules["edw"] = edw

    mod = types.ModuleType(name)
    mod.__file__ = str(path)
    mod.__dict__["_OpList"] = _OpList
    exec(compile(src, str(path), "exec"), mod.__dict__)
    return mod


# ── a scripted EDW connection ───────────────────────────────────────────────

class _Cursor:
    def __init__(self, scenario, sink):
        self.scenario = scenario
        self.sink = sink
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, args=None):
        s = " ".join(sql.split())
        if s.startswith("select to_regclass"):
            self._rows = [(self.scenario.get("exists", True),)]
        elif s.startswith("delete from"):
            self.sink["deleted"].append(s)
            self._rows = []
        elif s.startswith("select count(*), max("):
            clocks = re.findall(r'max\("([A-Za-z_]+)"', s)
            self.sink["watermark_query"] = s
            wm = self.scenario.get("watermarks", {})
            self._rows = [tuple([self.scenario.get("rows", 0)]
                                + [wm.get(c) for c in clocks])]
        else:                                    # pragma: no cover - a new query
            raise AssertionError(f"scripted connection saw unexpected SQL: {s}")

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, scenario):
        self.scenario = scenario
        self.sink = {"deleted": [], "commits": 0}

    def cursor(self):
        return _Cursor(self.scenario, self.sink)

    def commit(self):
        self.sink["commits"] += 1

    def close(self):
        pass


class _Pager:
    """Stand-in for the HTTP pager: one page, one advertised total.

    `delay_s` simulates a slow page-1 query (the ticket routes run a `COUNT(*)`
    over ~3.5M rows first, ~20 s): `pages()` waits, then records the instant the
    page was SERVED, so a test can see whether the route's reported `cut`
    precedes or follows the rows it landed.
    """
    calls: list = []
    served_at: list = []
    delay_s: float = 0.0

    def __init__(self, path, params, max_page_fetch=None):
        self.path = path
        self.params = dict(params)
        _Pager.calls.append(self)
        self.advertised_total = len(ROWS)

    def pages(self):
        if _Pager.delay_s:
            time.sleep(_Pager.delay_s)
        _Pager.served_at.append(datetime.now(timezone.utc))
        yield [dict(r) for r in ROWS]


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines: list = []

    def emit(self, record):
        self.lines.append(record.getMessage())

    def text(self):
        return "\n".join(self.lines)


def drive(mod, raw_cols, rows, watermarks, *, pager_cls=None, **route):
    """Run ingest_table for support_tickets against a scripted raw table.

    `route` overrides the call kwargs (task_id, strategy, cut_from, plus any
    context the route reads — `dag`, `ti`); `pager_cls` swaps the HTTP pager.
    """
    scenario = {"exists": bool(raw_cols), "rows": rows, "watermarks": watermarks}
    conn = _Conn(scenario)
    mod._edw_conn = lambda: conn
    mod._acquire_table_lock = lambda *a, **kw: None
    mod._release_table_lock = lambda *a, **kw: None
    mod._ensure_schema = lambda *a, **kw: None
    mod._ensure_table = lambda *a, **kw: None
    mod._detect_schema_drift = lambda *a, **kw: None
    mod._raw_columns = lambda *a, **kw: list(raw_cols)
    written = {"rows": 0}

    def _upsert(c, schema, table, batch, pk_col, raw_cols_, extracted_at):
        written["rows"] += len(batch)
        return len(batch)

    mod._upsert_rows = _upsert
    pager_cls = pager_cls or _Pager
    mod._Pager = pager_cls
    pager_cls.calls = []
    if hasattr(pager_cls, "served_at"):
        pager_cls.served_at = []

    cap = _Capture()
    logger = logging.getLogger(mod.log.name)
    logger.addHandler(cap)
    logger.setLevel(logging.DEBUG)
    kwargs = {
        "task_id": "support_tickets",
        "api_path": "/support/tickets",
        "raw_schema": "raw_support",
        "raw_table": "tickets",
        "pk_col": "id",
        "strategy": "incremental",
        "watermark_col": "created_at",
        "api_start_param": "created_after",
        "api_end_param": "created_before",
    }
    kwargs.update(route)
    try:
        result = mod.ingest_table(**kwargs)
    finally:
        logger.removeHandler(cap)
    return result, conn, cap, written["rows"]


class _StandInDag:
    """Just enough of an Airflow DAG for `cut_from`'s task resolution."""

    def __init__(self, task_ids):
        self.tasks = [types.SimpleNamespace(task_id=t) for t in task_ids]


class _StandInTi:
    """`xcom_pull(task_ids=[...])` out of a plain dict, like a real XCom."""

    def __init__(self, xcom):
        self._xcom = xcom

    def xcom_pull(self, task_ids=None, **kw):
        if isinstance(task_ids, str):
            task_ids = [task_ids]
        return [self._xcom.get(t) for t in (task_ids or [])]


# ── 1. rows present, the clock carries no value (the reported defect) ───────

def test_all_null_clock_takes_a_whole_table_read():
    mod = load()
    result, conn, cap, upserted = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=28_324,
        watermarks={"created_at": None, "updated_at": None},
    )
    assert result["delta"] is False, (
        f"an all-NULL clock took the DELTA branch (delta={result['delta']!r}, "
        f"windows={result['windows']!r}) — that is a delta from the beginning of "
        f"time reported as a clean run")
    assert not result["windows"].get("created_at"), result["windows"]
    assert conn.sink["deleted"], (
        "the transition load did not delete the raw table first: a whole-table "
        "read must mirror, or a source-deleted row lingers forever")
    assert upserted == len(ROWS), upserted
    for pager in _Pager.calls:
        assert "created_after" not in pager.params, (
            f"the pager was asked for created_after={pager.params.get('created_after')!r} "
            f"— an absent watermark must be a full read, never an unbounded delta")
        assert "updated_after" not in pager.params, pager.params
    text = cap.text()
    assert "holds 28324 row(s) but MAX(created_at/updated_at) is NULL" in text, text
    assert "whole-table read" in text, text
    assert "every row is NULL" in text, (
        f"the warning does not name the shape (rows present, all values NULL):\n{text}")


def test_all_null_clock_warning_separates_the_two_shapes():
    mod = load()
    _result, _conn, cap, _ = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=0,
        watermarks={"created_at": None, "updated_at": None},
    )
    text = cap.text()
    assert "the table is empty" in text, text
    assert "every row is NULL" not in text, (
        "an empty table was reported as a pre-promotion load — the two shapes "
        f"need different follow-up:\n{text}")


def test_one_null_state_clock_is_enough_to_take_the_full_read():
    """A readable insert clock with an all-NULL STATE clock still cannot delta:
    the state pass has no bound either, and skipping it silently loses every
    in-place transition."""
    mod = load()
    result, conn, cap, _ = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=1_204,
        watermarks={"created_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
                    "updated_at": None},
    )
    assert result["delta"] is False, result
    assert conn.sink["deleted"], "no delete on the transition read"
    assert "MAX(updated_at) is NULL" in cap.text(), cap.text()
    assert "created_at" not in cap.text().split("MAX(")[1].split(")")[0], (
        "the warning named the clock that IS carried")


# ── 2. the heal: the very next run deltas on the clock it just filled ──────

def test_after_the_full_read_the_next_run_deltas():
    mod = load()
    result, conn, cap, _ = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=len(ROWS),
        watermarks={"created_at": datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc),
                    "updated_at": datetime(2026, 12, 2, 9, 45, tzinfo=timezone.utc)},
    )
    assert result["delta"] is True, result
    assert not conn.sink["deleted"], (
        "a computable delta deleted the raw table — an incremental load must "
        "never truncate")
    assert result["windows"] == {
        "created_at": "2026-12-02T09:30:00+00:00",
        "updated_at": "2026-12-02T09:45:00+00:00",
    }, result["windows"]
    starts = {(p.path, tuple(sorted(p.params.items()))) for p in _Pager.calls}
    assert ("/support/tickets",
            (("created_after", "2026-12-02T09:30:00+00:00"),
             ("created_before", result["window_end"]))) == \
        sorted(starts, key=str)[0], (
            "the insert-clock pass did not carry created_after=<MAX(created_at)>: "
            f"{sorted(starts, key=str)}")
    assert "MAX(created_at) is NULL" not in cap.text(), cap.text()


# ── 3. the missing-COLUMN arm keeps taking the same branch ─────────────────

def test_missing_clock_column_still_takes_the_whole_table_read():
    mod = load()
    result, conn, cap, _ = drive(
        mod,
        raw_cols=["id", "created_at"],       # updated_at not there yet
        rows=812,
        watermarks={},
    )
    assert result["delta"] is False, result
    assert conn.sink["deleted"], "the missing-column transition stopped mirroring"
    assert "not the clock column(s) updated_at" in cap.text(), cap.text()


def test_first_load_of_an_absent_table_does_not_query_a_watermark():
    """`table_exists` False: no clock query, no delete, plain full read."""
    mod = load()
    result, conn, _cap, _ = drive(mod, raw_cols=[], rows=0, watermarks={})
    assert result["delta"] is False
    assert not conn.sink["deleted"], (
        "a first load issued a DELETE against a table that does not exist — "
        "UndefinedTable fails every table of a brand-new schema")


def test_pager_walks_to_the_list_end_when_the_source_grows():
    """t_f7698f0e: a full-load walk must not stop at the FIRST page's total.

    The support routes page a MOVING list (`ORDER BY created_dt DESC,
    comment_id DESC`), so a live generator prepends rows while the walk is in
    progress. Stopping at the first response's `total` left the TAIL (its oldest
    rows) beyond the cutoff — measured on prod/109 2026-12-19:
    raw_support.ticket_comments landed 1,314,999 rows against the 1,315,669 the
    first response advertised, and `verify_raw_vs_source` failed direction 1.
    This scripted source grows by one row per fetch (inside the 1/20 page
    overlap, on a 4-row page): the old stop rule dropped the oldest pre-existing
    row, the walk-to-end rule drops none.
    """
    mod = load()

    class _Resp:
        def __init__(self, body):
            self._body = body

        def raise_for_status(self):
            pass

        def json(self):
            return self._body

    lst = [f"r{i:03d}" for i in range(12)]      # r000 is the newest (index 0)
    newborn = {"n": 0}
    calls = {"n": 0}

    def fake_request_page(url, params, timeout, path):
        calls["n"] += 1
        lst.insert(0, f"n{newborn['n']:03d}")   # the generator prepends one row
        newborn["n"] += 1
        offset, limit = int(params["offset"]), int(params["limit"])
        return _Resp({"data": [{"id": r} for r in lst[offset:offset + limit]],
                      "total": len(lst), "limit": limit, "offset": offset})

    mod._request_page = fake_request_page
    pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=4)
    landed = []
    for page in pager.pages():
        landed.extend(row["id"] for row in page)

    pre_existing = {f"r{i:03d}" for i in range(12)}
    missing = sorted(pre_existing - set(landed))
    assert not missing, (
        f"the walk stopped at the first page's total and lost {len(missing)} "
        f"row(s) that were in the source before the first request: "
        f"{missing[:5]} (landed {len(set(landed))} distinct of "
        f"{pager.advertised_total} advertised, {calls['n']} fetches)")
    assert pager.advertised_total == 13, pager.advertised_total
    assert calls["n"] > 5, calls["n"]


# ── 4. the read cut is the instant the reads ENDED, not the task start ──────

class _TwoPagePager:
    """Two pages served at different instants: page 1 immediately, page 2 after
    a wait. Pins that the reported cut is the end of the read, not only the
    first page (a full walk can serve a row inserted while it runs on a later
    page — the ticket routes page by backdated business time)."""
    calls: list = []
    served_at: list = []
    page_delay_s: float = 0.0

    def __init__(self, path, params, max_page_fetch=None):
        self.path = path
        self.params = dict(params)
        _TwoPagePager.calls.append(self)
        self.advertised_total = len(ROWS)

    def pages(self):
        _TwoPagePager.served_at.append(datetime.now(timezone.utc))
        yield [dict(ROWS[0])]
        if _TwoPagePager.page_delay_s:
            time.sleep(_TwoPagePager.page_delay_s)
        _TwoPagePager.served_at.append(datetime.now(timezone.utc))
        yield [dict(ROWS[1])]


def test_cut_follows_the_page_response_not_the_task_start():
    """t_b3f4b7b8 — the defect itself. The reported cut used to be `extracted_at`
    (the task start), which PRECEDES the page-1 query by the route's own read
    latency (a `COUNT(*)` over ~3.5M rows is ~20 s on the ticket routes). A
    referencing route windowed to it, so a ticket created in that gap was outside
    `support_tickets`' window while the child's page 1 carried its actions — 2
    orphan `raw_support.ticket_actions` rows on test/107, `dbt_test_staging` red
    on `relationships_stg_support_ticket_actions_ticket_id`.

    This drives a route whose page is served AFTER a wait and asserts the cut
    FOLLOWS the page it landed (and is later than the task-start `window_end`
    the query was bounded by). On the pre-fix code `cut == window_end` and both
    are before the page was served."""
    mod = load()
    _Pager.delay_s = 0.06
    try:
        result, _conn, _cap, _ = drive(
            mod,
            raw_cols=["id", "created_at", "updated_at"],
            rows=len(ROWS),
            watermarks={"created_at": datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc),
                        "updated_at": datetime(2026, 12, 2, 9, 45, tzinfo=timezone.utc)},
        )
    finally:
        _Pager.delay_s = 0.0
    served = _Pager.served_at[0]
    cut = datetime.fromisoformat(result["cut"])
    window_end = datetime.fromisoformat(result["window_end"])
    assert result["delta"] is True, result
    assert cut.tzinfo is not None, result["cut"]
    assert cut >= served, (
        f"the reported cut {result['cut']} PRECEDES the page it landed (served "
        f"at {served.isoformat()}): a referencing route windowed to it excludes "
        f"a parent row the child's page carried")
    assert cut > window_end, (
        f"the read cut {result['cut']} is not LATER than the task-start window "
        f"bound {result['window_end']} — it is still stamped at task start")
    assert _Pager.calls[0].params.get("created_before") == result["window_end"], (
        "the delta's created_before is no longer the run's window bound")


def test_cut_is_the_end_of_the_walk_not_the_first_page():
    """The cut must cover EVERY page the walk served: a full route pages by
    backdated business time (`created_dt`), so a row inserted while it runs can
    land on a later page with an insert clock later than page 1's response. The
    bound the parent's window must reach is the LAST page's instant."""
    mod = load()
    _TwoPagePager.page_delay_s = 0.06
    try:
        result, _conn, _cap, _ = drive(
            mod,
            raw_cols=["id", "created_at"],
            rows=len(ROWS),
            watermarks={"created_at": datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc)},
            task_id="voice_calls", api_path="/support/voice/calls",
            raw_table="calls", pk_col="id",
            pager_cls=_TwoPagePager,
        )
    finally:
        _TwoPagePager.page_delay_s = 0.0
    assert len(_TwoPagePager.served_at) == 2, _TwoPagePager.served_at
    page1_at, page2_at = _TwoPagePager.served_at
    cut = datetime.fromisoformat(result["cut"])
    assert cut >= page2_at > page1_at, (
        f"cut {result['cut']} does not cover the last page (page 1 served at "
        f"{page1_at.isoformat()}, page 2 at {page2_at.isoformat()})")


def test_a_referenced_route_windows_to_its_childrens_read_end():
    """The consuming half: `support_tickets`' window end IS its children's
    reported cut (`max(cut_from)`), on both clock passes. A full child whose
    page-1 COUNT(*) is slow reports a cut after its own read — so the parent's
    `created_before`/`updated_before` reach every row the child's pages landed,
    not the child's task start."""
    mod = load()
    _Pager.delay_s = 0.06
    try:
        child, _c, _cap, _ = drive(
            mod,
            raw_cols=["id"],
            rows=len(ROWS),
            watermarks={},
            task_id="support_ticket_actions", api_path="/support/ticket-actions",
            raw_table="ticket_actions", pk_col="id", strategy="full",
            watermark_col=None, api_start_param=None, api_end_param=None,
        )
    finally:
        _Pager.delay_s = 0.0
    # XCom round-trips through JSON: the cut arrives as a string, like a real run.
    child_xcom = json.loads(json.dumps(child, default=str))
    dag = _StandInDag(["ingest_raw_support.support_ticket_actions",
                       "ingest_raw_support.support_tickets"])
    ti = _StandInTi({"ingest_raw_support.support_ticket_actions": child_xcom})
    parent, _c2, _cap2, _ = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=len(ROWS),
        watermarks={"created_at": datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc),
                    "updated_at": datetime(2026, 12, 2, 9, 45, tzinfo=timezone.utc)},
        cut_from=["support_ticket_actions"], dag=dag, ti=ti,
    )
    assert parent["delta"] is True, parent
    child_cut = datetime.fromisoformat(child["cut"])
    assert child_cut > datetime.fromisoformat(child["window_end"]), (
        "the child's cut did not follow its own task start — this fixture is "
        "not exercising the slow page")
    assert parent["window_end"] == child["cut"], (
        f"parent window_end {parent['window_end']} != child cut {child['cut']}")
    ends = set()
    for pager in _Pager.calls:
        for param in ("created_before", "updated_before"):
            value = pager.params.get(param)
            if value is not None:
                ends.add(value)
    assert ends == {child["cut"]}, (
        f"the parent's clock passes ended at {sorted(ends)}, not at the "
        f"child's reported cut {child['cut']}")


def test_a_child_without_a_cut_warns_and_falls_back_to_task_start():
    """A `cut_from` route whose children returned no cut falls back to its own
    task start — the pre-fix window — so it must SAY so rather than silently
    re-opening the orphan gap."""
    mod = load()
    dag = _StandInDag(["ingest_raw_support.support_ticket_actions",
                       "ingest_raw_support.support_tickets"])
    ti = _StandInTi({})                 # the child returned nothing on XCom
    result, _conn, cap, _ = drive(
        mod,
        raw_cols=["id", "created_at", "updated_at"],
        rows=len(ROWS),
        watermarks={"created_at": datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc),
                    "updated_at": datetime(2026, 12, 2, 9, 45, tzinfo=timezone.utc)},
        cut_from=["support_ticket_actions"], dag=dag, ti=ti,
    )
    assert "none of support_ticket_actions returned a read cut" in cap.text(), \
        cap.text()
    ends = {p.params.get("created_before") for p in _Pager.calls}
    assert result["window_end"] in ends, (
        f"the fallback window {result['window_end']} was not what the pager was "
        f"asked for: {sorted(str(e) for e in ends)}")


# ── runner ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if len(sys.argv) > 1:
        DAGS = pathlib.Path(sys.argv[1]).resolve()
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except AssertionError as e:
                failures += 1
                print(f"FAIL {name}: {e}")
            except Exception as e:              # a raise IS a failure here
                failures += 1
                print(f"FAIL {name}: {type(e).__name__}: {e}")
            else:
                print(f"ok   {name}")
    print(f"\n{'FAILED' if failures else 'PASSED'} ({failures} failure(s))")
    sys.exit(1 if failures else 0)
