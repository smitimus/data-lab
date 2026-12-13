"""
export_exec_report.py — data-lab#35/#36 daily executive report export.

Pulls the 8 charts on the "Store — Executive Performance Overview"
dashboard and writes each as a CSV into the MinIO S3 bucket `reports/`,
under a dated prefix. Runs inside the Airflow worker (which shares
`postgres_network` with `superset`, `minio` and the EDW).

WHY THE EDW, NOT SQL LAB (t_79c54bc0)
------------------------------------
This exporter used to run one SQL Lab query per chart through
`POST /api/v1/sqllab/execute/`. Superset caps that path at **5 per minute per
source IP** (`superset/superset_config.py`, `SUPERSET_RL_SQLLAB`, t_d41042aa),
and the exec dashboard carries 8 charts, so the sixth execute was a 429 on every
attempt — five `200`s then a `429`, measured twice on dev/106 on 2026-11-15.
The DAG therefore never completed a run anywhere.

The cap is a security control on *arbitrary SQL composed by a user* against the
EDW, so widening it to fit an exporter would re-open the hole it closed. But the
exporter never needed SQL Lab: it reduces every chart to
`select * from <schema>.<table> limit <ROW_LIMIT>` (it does not run the chart's
own query). Reading that mart table directly from the worker is the same read
without an arbitrary-SQL API in the path. Superset is now used only for
metadata — login, dashboard lookup, dashboard detail (chart ids), chart list,
dataset list — all of which stay on the default API budget and never touch
`/api/v1/sqllab`.

The EDW connection is the stack's shared one:
`record_source_freshness.connect` is the single place the EDW credentials and
the TLS policy (`sslmode: verify-full` + CA, t_2cecee9b) live, so this exporter
cannot drift from dbt's own connection (t_c033bbf2). No new secret is needed.

Consequences worth knowing:

* **The worker's identity, not the viewer's.** The CSVs are the whole mart
  table, not what a logged-in Superset user would see after row-level security.
  That was already true of the SQL Lab path (`SELECT *` executed as the
  Superset DB user) — this change does not narrow or widen it.
* **A read-only, bounded session.** The EDW connection is opened read-only (an
  exporter must never be able to write to the warehouse) with a
  `statement_timeout`, and each table is capped at `ROW_LIMIT` rows.
* **A table with no rows still writes its header**, so a consumer can tell
  "no rows today" from "the export failed". The old path wrote a zero-byte file.
* **Two charts on one dataset produce two identical CSVs** (charts 98/99 here
  share one dataset); the table is read once and reused.
* **Transient throttles are not failures.** `/api/v1/dashboard/`,
  `/api/v1/chart/` and `/api/v1/dataset/` sit on the general budget, but a busy
  browser session can still exhaust it. `_request` honours `Retry-After` and
  backs off exponentially instead of turning a normal throttle into a failed
  daily report, and when it does give up the error names the URL and the status
  rather than a bare `raise_for_status()` traceback.

The dashboard is resolved BY TITLE, not by hardcoded id — Superset ids drift
across seeds/reseeds (dashboard id 13 became 10 after the 2026-08 reseed and
broke this DAG with a 404; it is 11 on dev/106 today). Set DASHBOARD_ID env to
pin an id explicitly if the title lookup ever matches more than one dashboard.

Auth: Superset login as `admin` with the password generated on this host —
SUPERSET_ADMIN_PASSWORD, which global-env-sync.py pushes into airflow/.env and
airflow/compose.yaml passes into this container (t_8bfb10c8). The precedence is
stated once, in the Config block below.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal

import boto3
import requests
from botocore.client import Config
from psycopg2.extras import RealDictCursor

# The EDW connector lives next to the other history writers. It is imported from
# `dags/tools/` so the credentials + TLS policy stay in one place (see the module
# docstring); the same sys.path dance as `tools/record_volume_history.py` makes
# that work whether this module is reached as an Airflow task, as a script, or
# through a by-path load from the test suite.
_TOOLS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

from record_source_freshness import connect as connect_edw  # noqa: E402

# ---------------------------------------------------------------------------
# Config (injected via airflow/.env / global.env -> container env)
# ---------------------------------------------------------------------------
SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://superset:8088")
SUPERSET_USER = os.environ.get("SUPERSET_USER", "admin")
# The Superset admin password is generated per host since t_8bfb10c8 and reaches
# this container as SUPERSET_ADMIN_PASSWORD (global.env -> global-env-sync.py ->
# airflow/.env -> airflow/compose.yaml's `environment:`).
PUBLISHED_ADMIN_DEFAULT = "admin"


def _superset_password() -> str:
    """The password the Superset login uses, and why the order is this one.

    * SUPERSET_ADMIN_PASSWORD — the per-host generated value (t_8bfb10c8). It
      wins, because it is the only one that tracks a rotation.
    * SUPERSET_PASS — the pre-t_8bfb10c8 name. Still honoured: a slot that has
      not had the deploy has no generated key, and this module must not fail to
      import there (that would hide every DAG, not just the report). It is read
      only when the generated key is absent, so a stale `SUPERSET_PASS=admin`
      left in an .env cannot shadow a rotated value — the round-1 review caught
      the docstring claiming the opposite of the code.
    * `admin` — the published default, i.e. what an un-deployed slot runs. Last
      resort, and warned about below so nobody has to infer it from a 401.
    """
    return (
        os.environ.get("SUPERSET_ADMIN_PASSWORD")
        or os.environ.get("SUPERSET_PASS")
        or PUBLISHED_ADMIN_DEFAULT
    )


SUPERSET_PASS = _superset_password()
if not (os.environ.get("SUPERSET_ADMIN_PASSWORD") or os.environ.get("SUPERSET_PASS")):
    logging.getLogger(__name__).warning(
        "export_exec_report: neither SUPERSET_ADMIN_PASSWORD nor SUPERSET_PASS is set; "
        "falling back to the published default `admin`. The export fails with a 401 on "
        "a host whose Superset admin password has been rotated (t_4c96a817)."
    )

# Dashboard resolved by title by default (ids drift across reseeds; the old
# hardcoded id 13 went 404 after the 2026-08 reseed). DASHBOARD_ID env pins
# a specific id when needed.
DASHBOARD_TITLE = os.environ.get(
    "DASHBOARD_TITLE", "Store — Executive Performance Overview"
)
DASHBOARD_ID = (
    int(os.environ["DASHBOARD_ID"]) if os.environ.get("DASHBOARD_ID") else None
)

# Read from env at import (global.env carries these on every slot, generated by
# install.sh / generate-secrets.sh since t_521f96b2). The defaults below are the
# values this tree published until then: they stay as the last resort so the DAG
# still imports on a slot that predates the deploy, and they no longer
# authenticate anywhere the generated pair is live.
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://objectstore:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "adminadmin")
S3_BUCKET = os.environ.get("S3_BUCKET", "reports")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")

# One CSV per chart, no more than this many rows per chart (parity with the
# `LIMIT 10000` the SQL Lab path sent).
ROW_LIMIT = int(os.environ.get("EXPORT_ROW_LIMIT", "10000"))
# A `select *` over a mart that is being rebuilt behind a lock must not hang the
# task; the largest mart here is ~10k rows and reads in well under a second.
STATEMENT_TIMEOUT_MS = int(os.environ.get("EXPORT_STATEMENT_TIMEOUT_MS", "120000"))

# Transient-throttle handling. 5 attempts with a 5s/10s/20s/40s backoff clears a
# 5-per-minute window twice over; `Retry-After` shortens or extends the wait.
HTTP_ATTEMPTS = int(os.environ.get("EXPORT_HTTP_ATTEMPTS", "5"))
HTTP_BACKOFF_SECONDS = float(os.environ.get("EXPORT_HTTP_BACKOFF_SECONDS", "5"))
HTTP_MAX_WAIT_SECONDS = float(os.environ.get("EXPORT_HTTP_MAX_WAIT_SECONDS", "120"))
HTTP_RETRY_STATUSES = frozenset({429, 502, 503, 504})

# Indirection so the test suite can run the retry logic without waiting.
_sleep = time.sleep


def _retry_after_seconds(response) -> float | None:
    """`Retry-After` in seconds, or None when absent/unparseable."""
    raw = (response.headers or {}).get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(str(raw).strip()))
    except (TypeError, ValueError):
        return None


def _request(method: str, url: str, what: str, *, headers=None, timeout=30, **kw):
    """One Superset HTTP call, retried while the answer is a transient throttle.

    429 is a normal outcome of a rate-limited API: the request was well-formed,
    the budget was full. Retrying after the window is the correct response, so
    this never raises `HTTPError` for a retryable status — it waits and tries
    again, and only when the attempts are spent does it raise a RuntimeError
    that names the URL, the status and the body it got.
    """
    delay = HTTP_BACKOFF_SECONDS
    for attempt in range(1, HTTP_ATTEMPTS + 1):
        try:
            r = requests.request(method, url, headers=headers, timeout=timeout, **kw)
        except requests.exceptions.RequestException as exc:
            if attempt >= HTTP_ATTEMPTS:
                raise RuntimeError(
                    f"{what}: {method} {url} failed after {attempt} attempts: "
                    f"{exc.__class__.__name__}: {exc}"
                ) from exc
            _sleep(delay)
            delay = min(delay * 2, HTTP_MAX_WAIT_SECONDS)
            continue

        if r.status_code not in HTTP_RETRY_STATUSES:
            return r
        if attempt >= HTTP_ATTEMPTS:
            raise RuntimeError(
                f"{what}: {method} {url} still HTTP {r.status_code} after "
                f"{attempt} attempts: {r.text[:300]}"
            )
        wait = _retry_after_seconds(r)
        _sleep(delay if wait is None else min(wait, HTTP_MAX_WAIT_SECONDS))
        delay = min(delay * 2, HTTP_MAX_WAIT_SECONDS)
    raise AssertionError("unreachable")  # pragma: no cover - loop always returns/raises


def _get_json_result(r, what: str) -> dict:
    """Return response JSON's `result`, raising a clear error otherwise."""
    if r.status_code != 200:
        raise RuntimeError(f"{what}: Superset returned HTTP {r.status_code}: {r.text[:300]}")
    body = r.json()
    if "result" not in body:
        raise RuntimeError(f"{what}: Superset response has no 'result' key: {str(body)[:300]}")
    return body["result"]


def _superset_get(token: str, path: str, what: str) -> dict:
    r = _request(
        "GET", f"{SUPERSET_URL}{path}", what,
        headers={"Authorization": f"Bearer {token}"}, timeout=30,
    )
    return _get_json_result(r, what)


def _superset_list(token: str, path: str, what: str) -> list[dict]:
    """Every row of a Superset list endpoint.

    `page_size` is capped server-side at 100 (asking for 500 still returns 100
    of 101 charts), so a single call is not proof of completeness — follow
    `count` until it is satisfied, and fail loudly rather than export a short
    dashboard if that loop ever runs away.
    """
    page_size = 100
    rows: list[dict] = []
    for page in range(50):
        r = _request(
            "GET", f"{SUPERSET_URL}{path}?q=(page_size:{page_size},page:{page})",
            what, headers={"Authorization": f"Bearer {token}"}, timeout=60,
        )
        if r.status_code != 200:
            raise RuntimeError(f"{what}: Superset returned HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        if not isinstance(body, dict) or "result" not in body:
            raise RuntimeError(f"{what}: Superset response has no 'result' key: {str(body)[:300]}")
        batch = body.get("result") or []
        rows.extend(batch)
        total = body.get("count")
        if not batch or (isinstance(total, int) and len(rows) >= total):
            return rows
    raise RuntimeError(f"{what}: gave up after 50 pages ({len(rows)} rows)")


def _superset_token() -> str:
    r = _request(
        "POST", f"{SUPERSET_URL}/api/v1/security/login", "superset login",
        json={"username": SUPERSET_USER, "password": SUPERSET_PASS, "provider": "db"},
        timeout=20,
    )
    if r.status_code != 200:
        raise RuntimeError(f"superset login: HTTP {r.status_code}: {r.text[:300]}")
    return r.json()["access_token"]


def _dashboard_id(token: str) -> int:
    """Resolve the exec dashboard id by title (ids drift across reseeds)."""
    if DASHBOARD_ID is not None:
        return DASHBOARD_ID
    dashboards = _superset_list(token, "/api/v1/dashboard/", "dashboard list")
    for d in dashboards:
        if d.get("dashboard_title") == DASHBOARD_TITLE:
            return int(d["id"])
    titles = ", ".join(str(d.get("dashboard_title")) for d in dashboards)[:400]
    raise RuntimeError(
        f"dashboard '{DASHBOARD_TITLE}' not found in Superset. "
        f"Available dashboards: {titles}"
    )


def _dataset_id_for_chart(meta: dict) -> int:
    """The dataset id of a chart, from whichever field this Superset exposes.

    `/api/v1/chart/<id>` returns `datasource` as `"<id>__table"` inside `params`;
    the list endpoint carries a first-class `datasource_id` instead. Both are
    tried so a change in either payload does not silently produce an empty map.
    """
    if meta.get("datasource_id") is not None:
        return int(meta["datasource_id"])
    params = meta.get("params")
    form_data = meta.get("form_data") or {}
    if isinstance(params, str):
        params = json.loads(params or "{}")
    raw = (params or {}).get("datasource") or form_data.get("datasource")
    if raw is None:
        raise RuntimeError(
            f"chart {meta.get('id')}: Superset returned no datasource id "
            f"(keys: {sorted(meta)})"
        )
    return int(str(raw).split("__")[0])


def _chart_table_map(token: str, dashboard_id: int, edw_database: str | None = None) -> list[dict]:
    """Return [{chart_id, slice_name, dataset_id, schema, table}] for the dashboard.

    Three reads on the default API budget (dashboard detail, chart list, dataset
    list) and no per-chart or SQL Lab call.

    A chart whose dataset is not a physical table in THIS exporter's database is
    an error, not a skipped chart: `select * from <schema>.<table>` is only a
    faithful export when the table is the one the chart is built on, and a
    virtual dataset's `sql` would make the CSV a different query's answer.
    """
    dash = _superset_get(token, f"/api/v1/dashboard/{dashboard_id}",
                         f"dashboard {dashboard_id}")
    pj = json.loads(dash.get("position_json") or "{}")
    chart_ids = sorted(
        {v["meta"]["chartId"] for v in pj.values()
         if isinstance(v, dict) and v.get("type") == "CHART"}
    )
    if not chart_ids:
        raise RuntimeError(
            f"dashboard {dashboard_id}: position_json exposes no charts "
            f"({len(pj)} components) — refusing to export an empty report"
        )

    charts = {c["id"]: c for c in _superset_list(token, "/api/v1/chart/", "chart list")}
    datasets = {d["id"]: d for d in _superset_list(token, "/api/v1/dataset/", "dataset list")}

    out = []
    for cid in chart_ids:
        meta = charts.get(cid)
        if meta is None:
            raise RuntimeError(f"chart {cid} is on dashboard {dashboard_id} but the chart list has no such id")
        ds_id = _dataset_id_for_chart(meta)
        ds = datasets.get(ds_id)
        if ds is None:
            raise RuntimeError(f"chart {cid} ({meta.get('slice_name')}): dataset {ds_id} not in the dataset list")
        if (ds.get("kind") or "physical") != "physical":
            raise RuntimeError(
                f"chart {cid} ({meta.get('slice_name')}) sits on dataset {ds_id}, "
                f"which is {ds.get('kind') or 'non-physical'} — this exporter reads the "
                f"physical table, so a virtual dataset cannot be exported faithfully"
            )
        if not ds.get("table_name") or not ds.get("schema"):
            raise RuntimeError(
                f"chart {cid}: dataset {ds_id} has no schema/table_name "
                f"(schema={ds.get('schema')!r}, table_name={ds.get('table_name')!r})"
            )
        catalog = ds.get("catalog") or ((ds.get("database") or {}).get("database_name"))
        if edw_database and catalog and str(catalog).lower() != str(edw_database).lower():
            raise RuntimeError(
                f"chart {cid} ({meta.get('slice_name')}) reads dataset {ds_id} from "
                f"Superset database {catalog!r}, but this exporter is connected to the "
                f"EDW database {edw_database!r} — refusing to write a CSV that is not "
                f"the chart's data"
            )
        out.append({
            "chart_id": cid,
            "slice_name": meta.get("slice_name") or f"chart_{cid}",
            "dataset_id": ds_id,
            "schema": ds["schema"],
            "table": ds["table_name"],
        })
    return out


def _quote_ident(name: str) -> str:
    """Quote a SQL identifier the PostgreSQL way (doubling embedded quotes)."""
    return '"' + str(name).replace('"', '""') + '"'


def _select_sql(schema: str, table: str, limit: int = ROW_LIMIT) -> str:
    """The one query this module issues: a bounded, fully-quoted read."""
    return f"select * from {_quote_ident(schema)}.{_quote_ident(table)} limit {int(limit)}"


def _connect_edw_readonly():
    """Open the shared EDW connection and put it in a read-only session.

    An exporter has no business writing to the warehouse, so the transaction is
    read-only at the session level — a stray DDL/DML in this module fails at the
    warehouse instead of mutating a mart.
    """
    conn = connect_edw()
    conn.set_session(readonly=True)
    return conn


def _fetch_table(conn, schema: str, table: str, limit: int = ROW_LIMIT):
    """Read one mart table; returns (columns, rows) in column order."""
    query = _select_sql(schema, table, limit)
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("set statement_timeout = %s", (STATEMENT_TIMEOUT_MS,))
        cur.execute(query)
        rows = cur.fetchall()
        columns = [d[0] for d in (cur.description or [])]
    conn.commit()
    return columns, [dict(r) for r in rows]


def _csv_value(value):
    """Stable text for one cell.

    SQL Lab answered with JSON, so a timestamp arrived as an ISO string and a
    Decimal as a number; psycopg2 hands over real Python types. Normalising here
    keeps the CSV bytes independent of the transport that produced them.
    """
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, sort_keys=True)
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def _rows_to_csv(columns: list[str], rows: list[dict]) -> bytes:
    buf = io.StringIO()
    if not columns:
        return b""
    w = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
    w.writeheader()
    for row in rows:
        w.writerow({c: _csv_value(row.get(c)) for c in columns})
    return buf.getvalue().encode("utf-8")


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
        config=Config(signature_version="s3v4"),
    )


def export(row_limit: int = ROW_LIMIT) -> dict:
    """Write one CSV per exec-dashboard chart, plus manifest.json, to MinIO."""
    token = _superset_token()
    conn = _connect_edw_readonly()
    try:
        with conn.cursor() as cur:
            cur.execute("select current_database()")
            edw_database = cur.fetchone()[0]
        conn.commit()

        dash_id = _dashboard_id(token)
        charts = _chart_table_map(token, dash_id, edw_database=edw_database)
        s3 = _s3_client()
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        prefix = f"exec-report/{day}"

        written = []
        # Charts 98/99 sit on one dataset, so read each table once per run.
        cache: dict[tuple[str, str], tuple[list[str], list[dict]]] = {}
        for c in charts:
            relation = (c["schema"], c["table"])
            if relation not in cache:
                cache[relation] = _fetch_table(conn, c["schema"], c["table"], row_limit)
            columns, rows = cache[relation]
            body = _rows_to_csv(columns, rows)
            name = c["slice_name"].replace(" ", "_").lower()
            key = f"{prefix}/{c['chart_id']:03d}_{name}.csv"
            s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="text/csv")
            written.append({
                "chart": c["slice_name"],
                "chart_id": c["chart_id"],
                "dataset_id": c["dataset_id"],
                "schema": c["schema"],
                "table": c["table"],
                "columns": len(columns),
                "rows": len(rows),
                "bytes": len(body),
                "key": key,
            })
    finally:
        conn.close()

    manifest = {
        "dashboard": dash_id,
        "dashboard_title": DASHBOARD_TITLE,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "edw",
        "database": edw_database,
        "row_limit": row_limit,
        "files": written,
    }
    s3.put_object(Bucket=S3_BUCKET, Key=f"{prefix}/manifest.json",
                  Body=json.dumps(manifest, indent=2).encode(),
                  ContentType="application/json")
    return {"prefix": prefix, "files": written}


def export_module_constants() -> dict:
    """Values worth logging once per run (helps a reader debug an export)."""
    return {
        "dashboard_title": DASHBOARD_TITLE,
        "row_limit": ROW_LIMIT,
        "s3_bucket": S3_BUCKET,
        "s3_endpoint": S3_ENDPOINT,
        "http_attempts": HTTP_ATTEMPTS,
    }


if __name__ == "__main__":
    print(json.dumps({"constants": export_module_constants()}, indent=2))
    print(json.dumps(export(), indent=2))
