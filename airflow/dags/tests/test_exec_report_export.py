#!/usr/bin/env python3
"""
Guards for the daily exec-report export (`export_exec_report.py`, t_79c54bc0)
=============================================================================

What this proves, and why each part is load-bearing:

  **The regression that started it.** The exporter used to run one SQL Lab query
  per chart against a `5 per minute` cap while the dashboard carries 8 charts, so
  it could never finish: five `200`s then a `429`, every attempt, on every slot.
  The fix reads the mart tables straight from the EDW. The failure mode of that
  fix is a well-meaning later edit putting SQL Lab back "because Superset is
  already imported" — which would look green in every other test and fail only
  on a live slot at 06:00. Case 1 fails on it statically (the source cannot
  mention the SQL Lab path at all), case 3 fails on it behaviourally (a full
  export makes zero HTTP calls to it).

  **The bulk-metadata traps.** `/api/v1/chart/` is capped at 100 rows per page
  regardless of `page_size` (measured: 101 charts, `page_size:500`, 100 came
  back), so a single call can silently truncate the dashboard's chart map —
  case 9 follows `count`. The chart LIST carries `datasource_id` while the chart
  DETAIL carries `datasource` only inside `params`, so both shapes are accepted
  (case 8) — the old code read the detail shape and would KeyError on the list.

  **A CSV is only faithful when it is the chart's own table.** A virtual dataset
  has `sql` instead of a table, and a dataset can belong to a Superset database
  other than this exporter's EDW. Either would produce a plausible-looking CSV
  of the wrong data, so both are refused (cases 5, 6).

  **The warehouse is read, never written.** The session is opened read-only and
  every statement issued during a full export is a `select`/`set` (cases 2, 4).

  **A throttle is not a failure.** A 429 that clears after the window is a
  normal outcome; it must be retried, and when it never clears the error must
  name the URL and status (cases 10, 11).

Run inside the airflow-worker container (it has requests/boto3/psycopg2 and the
DAG tree mounted; nothing here touches the network, S3, or a database):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_exec_report_export.py
    docker exec airflow-worker python -m unittest discover -s /opt/airflow/dags/tests -p 'test_exec_report_export.py'

The path is overridable (`DAGS_DIR`) so the suite can be pointed at a candidate
tree before it is copied onto a slot.
"""
from __future__ import annotations

import ast
import copy
import importlib.util
import json
import os
import sys
import types
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
MODULE_PATH = os.path.join(DAGS_DIR, "export_exec_report.py")


# ---------------------------------------------------------------------------
# Minimal stand-ins for the third-party imports, so the suite can also run on a
# workstation with no psycopg2/boto3. Inside the worker the real modules win.
# ---------------------------------------------------------------------------
def _install_stubs() -> None:
    def stub(name, **attrs):
        mod = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(mod, k, v)
        sys.modules[name] = mod
        return mod

    try:
        import boto3  # noqa: F401
    except ImportError:
        stub("boto3", client=lambda *a, **k: None)

    try:
        from botocore.client import Config  # noqa: F401
    except ImportError:
        botocore = sys.modules.get("botocore") or stub("botocore")
        botocore.client = types.SimpleNamespace(Config=object)
        stub("botocore.client", Config=object)

    try:
        import requests  # noqa: F401
    except ImportError:
        class RequestException(Exception):
            pass

        stub("requests",
             request=lambda *a, **k: None,
             exceptions=types.SimpleNamespace(RequestException=RequestException))

    try:
        from psycopg2.extras import RealDictCursor  # noqa: F401
    except ImportError:
        psycopg2 = sys.modules.get("psycopg2") or stub("psycopg2")
        psycopg2.extras = types.SimpleNamespace(RealDictCursor=dict)
        stub("psycopg2.extras", RealDictCursor=dict)


_install_stubs()


def _source() -> str:
    with open(MODULE_PATH, encoding="utf-8") as fh:
        return fh.read()


def load_module():
    """Load the module under test from DAGS_DIR by path (never from this dir)."""
    spec = importlib.util.spec_from_file_location("export_exec_report_under_test",
                                                  MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status=200, body=None, headers=None, text=None):
        self.status_code = status
        self._body = {} if body is None else body
        self.headers = headers or {}
        self.text = json.dumps(self._body) if text is None else text

    def json(self):
        return self._body


class Router:
    """A `requests` stand-in: answers by URL pattern and records every call."""

    class exceptions:  # mirror the shape `_request` touches
        class RequestException(Exception):
            pass

    def __init__(self, rules):
        # rules: list of (substring, FakeResponse | callable(method, url, kw) -> FakeResponse)
        self.rules = rules
        self.calls = []

    def request(self, method, url, **kw):
        self.calls.append((method, url, kw))
        for needle, answer in self.rules:
            if needle in url:
                return answer(method, url, kw) if callable(answer) else answer
        raise AssertionError(f"unexpected HTTP call: {method} {url}")

    def urls(self):
        return [url for _, url, _ in self.calls]


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.statements.append(sql)
        self._rows = self.conn.answer(sql, params)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    @property
    def description(self):
        cols = self.conn.last_columns
        return [(c,) for c in cols] if cols is not None else None


class FakeConn:
    """An EDW connection that serves tables from a dict and records statements."""

    def __init__(self, tables, database="grocery"):
        self.tables = tables                    # (schema, table) -> (columns, rows)
        self.database = database
        self.statements = []
        self.sessions = []
        self.commits = 0
        self.reads = []
        self.closed = False
        self.last_columns = None
        self._current = None

    def set_session(self, readonly=None, **kw):
        self.sessions.append({"readonly": readonly, **kw})

    def cursor(self, cursor_factory=None):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True

    # -- query answering ---------------------------------------------------
    def answer(self, sql, params=None):
        lowered = sql.strip().lower()
        if lowered.startswith("select current_database()"):
            self.last_columns = ["current_database"]
            return [(self.database,)]
        if lowered.startswith("set "):
            self.last_columns = None
            return []
        self.last_columns = None
        assert lowered.startswith("select * from "), f"non-select issued: {sql}"
        ident = sql.split(" from ", 1)[1]
        schema, rest = ident.split(".", 1)
        table = rest.split(" limit ", 1)[0]
        key = (schema.strip('"').replace('""', '"'), table.strip('"').replace('""', '"'))
        self.reads.append(key)
        columns, rows = self.tables[key]
        self.last_columns = list(columns)
        return [dict(r) for r in rows]


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket=None, Key=None, Body=b"", ContentType=None):
        self.objects.setdefault(Bucket, {})[Key] = {
            "body": Body, "content_type": ContentType,
        }

    def keys(self, bucket=None):
        bucket = bucket or next(iter(self.objects))
        return sorted(self.objects[bucket])


DASHBOARD_TITLE = "Store — Executive Performance Overview"
DASHBOARD_ID = 11

# (chart id, slice name, dataset id) — the shape of the live exec dashboard.
CHARTS = [
    (92, "Exec: Total Revenue", 1),
    (93, "Exec: Inventory On-Hand Value", 24),
    (94, "Exec: Shrink Value Lost", 25),
    (95, "Exec: Labor Cost", 26),
    (96, "Exec: Supply Chain Fill Rate", 34),
    (97, "Exec: Transport On-Time %", 28),
    (98, "Exec: Loyalty Active Rate", 17),
    (99, "Exec: Points Liability", 17),      # same dataset as 98 on purpose
]

DATASETS = {
    1: "mart_daily_revenue",
    24: "mart_inventory_valuation",
    25: "mart_shrinkage_analysis",
    26: "mart_labor_cost_by_department",
    34: "mart_supply_chain_kpis",
    28: "mart_route_efficiency",
    17: "mart_loyalty_engagement",
}


def fixture_tables():
    tables = {}
    for ds_id, table in DATASETS.items():
        tables[("mart", table)] = (
            ["metric_value", "label", "as_of", "ratio", "note"],
            [
                {"metric_value": Decimal("1234.50"), "label": f"{table}-row",
                 "as_of": date(2026, 11, 16), "ratio": 0.25, "note": None},
                {"metric_value": Decimal("0"), "label": "second",
                 "as_of": datetime(2026, 11, 16, 6, 0, tzinfo=timezone.utc),
                 "ratio": True, "note": "ok"},
            ],
        )
    return tables


def fixture_router(charts=None, datasets=None):
    charts = CHARTS if charts is None else charts
    datasets = datasets or [
        {"id": ds_id, "schema": "mart", "table_name": table,
         "kind": "physical", "catalog": "grocery", "database": {"id": 1}}
        for ds_id, table in DATASETS.items()
    ]
    position = {
        f"CHART-{cid}": {"type": "CHART", "meta": {"chartId": cid}}
        for cid, _, _ in charts
    }
    if charts:
        # The same chart can appear under two layout keys; the map must be a set.
        position["CHART-dup"] = {"type": "CHART", "meta": {"chartId": charts[0][0]}}
    position["MARKDOWN-1"] = {"type": "MARKDOWN", "meta": {"text": "not a chart"}}
    base = "http://superset:8088"
    return Router([
        ("/api/v1/security/login",
         FakeResponse(200, {"access_token": "test-token"})),
        (f"/api/v1/dashboard/?q=",
         FakeResponse(200, {"count": 1, "result": [
             {"id": DASHBOARD_ID, "dashboard_title": DASHBOARD_TITLE}]})),
        (f"/api/v1/dashboard/{DASHBOARD_ID}",
         FakeResponse(200, {"result": {"position_json": json.dumps(position)}})),
        ("/api/v1/chart/?q=",
         FakeResponse(200, {"count": len(charts), "result": [
             {"id": cid, "slice_name": name, "datasource_id": ds_id}
             for cid, name, ds_id in charts]})),
        ("/api/v1/dataset/?q=",
         FakeResponse(200, {"count": len(datasets), "result": datasets})),
    ])


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------
class ExportSourceShape(unittest.TestCase):
    """Static: the export cannot reach SQL Lab, and only ever SELECTs."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_module()
        cls.tree = ast.parse(_source())

    def test_1_source_never_mentions_the_sql_lab_path(self):
        """Docstrings may explain the defect; CODE may not reach the path again."""
        forbidden = ("sqllab", "sql_json", "sql_lab")
        live = ast.parse(_source())
        for node in ast.walk(live):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                                 ast.ClassDef)):
                body = node.body
                if (body and isinstance(body[0], ast.Expr)
                        and isinstance(body[0].value, ast.Constant)
                        and isinstance(body[0].value.value, str)):
                    body[0].value.value = ""      # blank the docstring, keep the node
        offenders = []
        for node in ast.walk(live):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                low = node.value.lower()
                if any(f in low for f in forbidden):
                    offenders.append(node.value[:120])
        self.assertEqual(
            offenders, [],
            "export_exec_report.py references the SQL Lab path in code again. The "
            "exporter must read the mart directly: 8 charts against a 5/minute cap "
            "is the exact defect t_79c54bc0 fixed (see the module docstring)."
        )

    def test_1b_no_mean_sql_lab_helper_exists(self):
        names = {n.name for n in ast.walk(self.tree)
                 if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
        self.assertNotIn("_run_sql", names)
        self.assertFalse([n for n in names if "sql_lab" in n or "sqllab" in n])

    def test_1c_export_reads_the_edw_and_writes_one_file_per_chart(self):
        export = next(n for n in ast.walk(self.tree)
                      if isinstance(n, ast.FunctionDef) and n.name == "export")
        called = {c.func.id for c in ast.walk(export)
                  if isinstance(c, ast.Call) and isinstance(c.func, ast.Name)}
        self.assertIn("_connect_edw_readonly", called)
        self.assertIn("_fetch_table", called)
        self.assertIn("_rows_to_csv", called)

    def test_1d_uses_the_shared_edw_connector(self):
        imported = [(n.module, [a.name for a in n.names])
                    for n in ast.walk(self.tree) if isinstance(n, ast.ImportFrom)]
        self.assertIn(("record_source_freshness", ["connect"]), imported)


class ExportBehaviour(unittest.TestCase):
    """Behavioural: a full export against fake Superset/EDW/S3."""

    def setUp(self):
        self.mod = load_module()
        self.conn = FakeConn(fixture_tables())
        self.s3 = FakeS3()
        self.router = fixture_router()
        self.mod.requests = self.router
        # Patch the SHARED connector, not `_connect_edw_readonly`, so the export
        # really runs the read-only session setup this suite pins.
        self.mod.connect_edw = lambda: self.conn
        self.mod._s3_client = lambda: self.s3
        self.mod._sleep = lambda _s: None

    def test_2_every_statement_is_a_select_or_a_session_setting(self):
        self.mod.export()
        bad = [s for s in self.conn.statements
               if not s.strip().lower().startswith(("select", "set "))]
        self.assertEqual(bad, [], f"the exporter issued a non-read statement: {bad}")

    def test_3_export_writes_eight_csvs_plus_a_manifest(self):
        result = self.mod.export()
        keys = self.s3.keys("reports")
        csvs = [k for k in keys if k.endswith(".csv")]
        self.assertEqual(len(csvs), 8, keys)
        self.assertIn(f"{result['prefix']}/manifest.json", keys)
        self.assertEqual(result["prefix"].split("/")[0], "exec-report")
        self.assertEqual(len(result["files"]), 8)

        manifest = json.loads(
            self.s3.objects["reports"][f"{result['prefix']}/manifest.json"]["body"])
        self.assertEqual(manifest["dashboard"], DASHBOARD_ID)
        self.assertEqual(manifest["dashboard_title"], DASHBOARD_TITLE)
        self.assertEqual(manifest["source"], "edw")
        self.assertEqual(manifest["database"], "grocery")
        self.assertEqual(len(manifest["files"]), 8)
        for entry in manifest["files"]:
            self.assertTrue(entry["key"].endswith(".csv"))
            self.assertEqual(entry["rows"], 2)
            self.assertEqual(entry["schema"], "mart")
            self.assertGreater(entry["bytes"], 0)

    def test_4_export_makes_no_sql_lab_call_and_no_per_chart_call(self):
        self.mod.export()
        urls = self.router.urls()
        self.assertFalse([u for u in urls if "sqllab" in u or "sql_json" in u], urls)
        # login + dashboard list + dashboard detail + chart list + dataset list
        self.assertEqual(len(urls), 5, urls)
        self.assertFalse([u for u in urls if "/api/v1/chart/9" in u],
                         "per-chart detail calls are back — the list call carries the map")

    def test_4b_the_edw_session_is_read_only(self):
        self.mod.export()
        self.assertEqual(self.conn.sessions, [{"readonly": True}])
        # one commit releases the database-name transaction, then one per table
        self.assertEqual(self.conn.commits, 1 + len(set(self.conn.reads)))
        self.assertTrue(self.conn.closed)

    def test_4c_csv_cells_are_stable_text(self):
        self.mod.export()
        key = next(k for k in self.s3.keys("reports") if "092_" in k)
        body = self.s3.objects["reports"][key]["body"].decode()
        lines = body.splitlines()
        self.assertEqual(lines[0], "metric_value,label,as_of,ratio,note")
        self.assertEqual(lines[1], '1234.50,mart_daily_revenue-row,2026-11-16,0.25,')
        self.assertEqual(
            lines[2],
            '0,second,2026-11-16T06:00:00+00:00,true,ok')

    def test_4d_a_shared_dataset_is_read_once_and_copied_verbatim(self):
        self.mod.export()
        self.assertEqual(self.conn.reads.count(("mart", "mart_loyalty_engagement")), 1,
                         f"table read more than once: {self.conn.reads}")
        shared = [k for k in self.s3.keys("reports") if "_exec:_loyalty" in k
                  or "098_" in k or "099_" in k]
        self.assertEqual(len(shared), 2, shared)
        bodies = {self.s3.objects["reports"][k]["body"] for k in shared}
        self.assertEqual(len(bodies), 1, "charts on one dataset must produce identical CSVs")

    def test_4e_an_empty_table_still_writes_its_header(self):
        tables = fixture_tables()
        tables[("mart", "mart_daily_revenue")] = (
            ["metric_value", "label"], [])
        self.conn.tables = tables
        self.mod.export()
        key = next(k for k in self.s3.keys("reports") if "092_" in k)
        self.assertEqual(
            self.s3.objects["reports"][key]["body"].decode().strip(),
            "metric_value,label",
            "a zero-row table must still carry its header, so 'no rows' is "
            "distinguishable from 'the export failed'")

    def test_4f_dashboard_ids_are_read_from_position_json(self):
        # 92 appears twice in the fixture position_json; the map must be a set.
        result = self.mod.export()
        self.assertEqual([f["chart_id"] for f in result["files"]],
                         [92, 93, 94, 95, 96, 97, 98, 99])


class MetadataGuards(unittest.TestCase):
    """Behavioural: the chart -> table map refuses shapes it cannot export."""

    def setUp(self):
        self.mod = load_module()
        self.mod.requests = fixture_router()
        self.mod._sleep = lambda _s: None
        self.token = "test-token"

    def test_5_a_virtual_dataset_is_refused(self):
        datasets = [{"id": 1, "schema": "mart", "table_name": "virtual_thing",
                     "kind": "virtual", "sql": "select 1", "catalog": "grocery"}]
        self.mod.requests = fixture_router(
            charts=[(92, "Exec: Total Revenue", 1)], datasets=datasets)
        with self.assertRaises(RuntimeError) as ctx:
            self.mod._chart_table_map(self.token, DASHBOARD_ID, edw_database="grocery")
        self.assertIn("virtual", str(ctx.exception))

    def test_6_a_dataset_in_another_database_is_refused(self):
        datasets = [{"id": 1, "schema": "mart", "table_name": "mart_daily_revenue",
                     "kind": "physical", "catalog": "elsewhere",
                     "database": {"id": 9, "database_name": "Elsewhere"}}]
        self.mod.requests = fixture_router(
            charts=[(92, "Exec: Total Revenue", 1)], datasets=datasets)
        with self.assertRaises(RuntimeError) as ctx:
            self.mod._chart_table_map(self.token, DASHBOARD_ID, edw_database="grocery")
        self.assertIn("elsewhere", str(ctx.exception).lower())

    def test_7_a_chart_with_no_dataset_is_refused(self):
        self.mod.requests = fixture_router(charts=[(92, "Exec: Total Revenue", 1)])
        self.mod.requests.rules = [
            (n, r if n != "/api/v1/chart/?q=" else FakeResponse(
                200, {"count": 1, "result": [{"id": 92, "slice_name": "x"}]}))
            for n, r in self.mod.requests.rules]
        with self.assertRaises(RuntimeError) as ctx:
            self.mod._chart_table_map(self.token, DASHBOARD_ID, edw_database="grocery")
        self.assertIn("datasource", str(ctx.exception))

    def test_8_the_chart_detail_datasource_shape_is_accepted(self):
        """`/chart/<id>` answers `datasource: "17__table"` inside `params`."""
        self.mod.requests = fixture_router(charts=[(98, "Exec: Loyalty Active Rate", 17)])
        self.mod.requests.rules = [
            (n, r if n != "/api/v1/chart/?q=" else FakeResponse(
                200, {"count": 1, "result": [
                    {"id": 98, "slice_name": "Exec: Loyalty Active Rate",
                     "params": json.dumps({"datasource": "17__table"})}]}))
            for n, r in self.mod.requests.rules]
        charts = self.mod._chart_table_map(self.token, DASHBOARD_ID,
                                           edw_database="grocery")
        self.assertEqual(charts[0]["table"], "mart_loyalty_engagement")
        self.assertEqual(charts[0]["dataset_id"], 17)

    def test_9_the_chart_list_is_paged_to_its_count(self):
        """`page_size` is capped at 100 server-side: a 101-chart instance needs 2 pages."""
        pages = {
            0: {"count": 101, "result": [{"id": i, "slice_name": f"c{i}",
                                          "datasource_id": 1} for i in range(100)]},
            1: {"count": 101, "result": [{"id": 100, "slice_name": "c100",
                                          "datasource_id": 1}]},
        }

        def answer(method, url, kw):
            page = 0 if "page:0" in url else 1
            return FakeResponse(200, pages[page])

        self.mod.requests = Router([("/api/v1/chart/?q=", answer)])
        rows = self.mod._superset_list("t", "/api/v1/chart/", "chart list")
        self.assertEqual(len(rows), 101)
        self.assertEqual(len(self.mod.requests.calls), 2)

    def test_10_select_sql_quotes_identifiers_and_caps_rows(self):
        sql = self.mod._select_sql('mart', 'x"; drop table t', 25)
        self.assertEqual(sql, 'select * from "mart"."x""; drop table t" limit 25')
        self.assertEqual(self.mod._select_sql("mart", "t"), 
                         'select * from "mart"."t" limit 10000')


class ThrottleHandling(unittest.TestCase):
    """A 429 is a normal outcome; a bare `raise_for_status()` is not the answer."""

    def setUp(self):
        self.mod = load_module()
        self.slept = []
        self.mod._sleep = lambda s: self.slept.append(s)

    def test_11_a_throttled_request_is_retried_after_retry_after(self):
        answers = [FakeResponse(429, {"message": "Too Many Requests"},
                                headers={"Retry-After": "2"}),
                   FakeResponse(200, {"result": []})]
        self.mod.requests = Router([("/api/v1/chart/", lambda *a: answers.pop(0))])
        r = self.mod._request("GET", "http://superset:8088/api/v1/chart/", "chart list")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(self.slept, [2.0])
        self.assertEqual(len(self.mod.requests.calls), 2)

    def test_11b_a_throttle_without_retry_after_backs_off_exponentially(self):
        answers = [FakeResponse(429), FakeResponse(429), FakeResponse(200, {})]
        self.mod.requests = Router([("/api/v1/chart/", lambda *a: answers.pop(0))])
        self.mod._request("GET", "http://superset:8088/api/v1/chart/", "chart list")
        self.assertEqual(self.slept, [5.0, 10.0])

    def test_12_a_throttle_that_never_clears_fails_with_diagnostics(self):
        self.mod.requests = Router([
            ("/api/v1/chart/",
             FakeResponse(429, {"message": "5 per 1 minute"},
                          headers={"Retry-After": "60"}, text="429 Too Many Requests"))])
        with self.assertRaises(RuntimeError) as ctx:
            self.mod._request("GET", "http://superset:8088/api/v1/chart/", "chart list")
        msg = str(ctx.exception)
        self.assertIn("429", msg)
        self.assertIn("http://superset:8088/api/v1/chart/", msg)
        self.assertIn("after 5 attempts", msg)
        self.assertNotIsInstance(ctx.exception, self.mod.requests.exceptions.RequestException)


if __name__ == "__main__":
    unittest.main(verbosity=2)
