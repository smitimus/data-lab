#!/usr/bin/env python3
"""Idempotent post-start setup for the Marmot data catalog (data-lab).

Runs on the slot host from start.sh after `start_or_fail marmot`. It does four
things, each safe to re-run:

  1. waits for the Marmot API and sets the `admin` password to
     MARMOT_ADMIN_PASSWORD (first start ships admin/admin and forces a change);
  2. ensures the read-only EDW role `marmot_reader` exists with
     MARMOT_READER_PASSWORD and SELECT on every non-system schema (in the EDW);
  3. creates or updates the three catalog pipelines (EDW Postgres, dbt grocery,
     Airflow DAGs), triggering each one only when it is newly created;
  4. prints a short summary — never a password.

Why a script and not init.sh/compose: Marmot's admin password and sources have
no declarative env/file seed, only the HTTP API. The credentials stay in
global.env; nothing secret is written into this file or into the catalog's
compose file.

Environment read from:
  ../global.env     (generated secrets, IP, POSTGRES_USER, dbt/grocery settings)
  ./.env            (resolved stack values: MARMOT_DIRECT_PORT, STACKS, ...)
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
STACK_DIR = HERE
ROOT = HERE.parent
GLOBAL_ENV = ROOT / "global.env"
STACK_ENV = HERE / ".env"

TIMEOUT = int(os.environ.get("MARMOT_BOOTSTRAP_TIMEOUT", "300"))
POLL = 3


def parse_env(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in "'\"":
            val = val[1:-1]
        out[key] = val
    return out


GLOBAL = parse_env(GLOBAL_ENV)
STENV = parse_env(STACK_ENV)


def cfg(key: str, default: str = "") -> str:
    """Prefer the stack .env, fall back to global.env (the sync should make them agree)."""
    return STENV.get(key) or GLOBAL.get(key) or default


IP = cfg("IP", "127.0.0.1")
DIRECT_PORT = cfg("MARMOT_DIRECT_PORT", "18980")
STACKS = cfg("STACKS", str(ROOT))
ADMIN_PASSWORD = cfg("MARMOT_ADMIN_PASSWORD")
READER_PASSWORD = cfg("MARMOT_READER_PASSWORD")
POSTGRES_USER = GLOBAL.get("POSTGRES_USER") or "postgres"
AIRFLOW_PASSWORD = cfg("AIRFLOW_WWW_USER_PASSWORD") or ADMIN_PASSWORD
AIRFLOW_PORT = cfg("AIRFLOW_PORT", "8080")
API = f"http://127.0.0.1:{DIRECT_PORT}"


def log(msg: str) -> None:
    print(f"  marmot-bootstrap: {msg}", flush=True)


def api(method: str, path: str, body=None, token: str | None = None, timeout: int = 60):
    req = urllib.request.Request(
        API + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Content-Type": "application/json",
            **({"Authorization": f"Bearer {token}"} if token else {}),
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            if not raw:
                return resp.status, None
            try:
                return resp.status, json.loads(raw)
            except Exception:
                return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()[:500]
    except Exception as exc:  # connection refused / timeout while starting
        return 0, str(exc)


def health_ok() -> bool:
    try:
        with urllib.request.urlopen(API + "/health", timeout=5) as r:
            return r.status == 200
    except Exception:
        return False


def wait_for_exchange(password: str | None) -> None:
    """Poll /health until a login exchange succeeds within TIMEOUT."""
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        if health_ok():
            if password:
                status, data = api("POST", "/api/v1/users/login",
                                   {"username": "admin", "password": password}, timeout=15)
                if status == 200 and isinstance(data, dict) and data.get("access_token"):
                    return
            status, data = api("POST", "/api/v1/users/login",
                               {"username": "admin", "password": "admin"}, timeout=15)
            if status == 200 and isinstance(data, dict):
                return
        time.sleep(POLL)
    raise SystemExit("marmot-bootstrap: API did not answer an admin login within "
                     f"{TIMEOUT}s — inspect `docker logs marmot`")


def login(attempt_password: str) -> tuple[dict | None, str | None]:
    status, data = api("POST", "/api/v1/users/login",
                       {"username": "admin", "password": attempt_password}, timeout=30)
    if status == 200 and isinstance(data, dict) and data.get("access_token"):
        return data, attempt_password
    return None, None


def login_after_ready() -> tuple[str, str]:
    """Return (access token, current password). Sets the target password if still default."""
    if not ADMIN_PASSWORD:
        raise SystemExit("marmot-bootstrap: MARMOT_ADMIN_PASSWORD is not set in global.env/.env")
    wait_for_exchange(ADMIN_PASSWORD)
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        data, pw = login(ADMIN_PASSWORD)
        if data and not data.get("requires_password_change"):
            return data["access_token"], ADMIN_PASSWORD
        data, pw = login("admin")
        if not data:
            time.sleep(POLL)
            continue
        # admin/admin is only valid on a fresh catalog (or one never bootstrapped).
        status, res = api("POST", "/api/v1/users/update-password",
                          {"current_password": pw, "new_password": ADMIN_PASSWORD},
                          token=data["access_token"], timeout=30)
        if status not in (200, 204):
            raise SystemExit(f"marmot-bootstrap: could not set admin password (HTTP {status}): {res}")
        log("set admin password to MARMOT_ADMIN_PASSWORD (matches CONSOLE_PASSWORD)")
        data, pw = login(ADMIN_PASSWORD)
        if data and not data.get("requires_password_change"):
            return data["access_token"], ADMIN_PASSWORD
        time.sleep(POLL)
    raise SystemExit("marmot-bootstrap: admin password exchange did not settle within "
                     f"{TIMEOUT}s — if the catalog password was changed by hand, reconcile it "
                     "with global.env (see marmot/README.md, rotating credentials)")


def wait_for_plugins(token: str) -> None:
    required = {"postgresql", "dbt", "airflow"}
    deadline = time.time() + TIMEOUT
    last = ""
    while time.time() < deadline:
        status, data = api("GET", "/api/v1/plugins", token=token, timeout=30)
        if status == 200 and isinstance(data, dict):
            plugins = data.get("plugins") or []
            ids = {p.get("id") for p in plugins if isinstance(p, dict)}
            if not data.get("loading", False) and required.issubset(ids):
                return
            last = f"loading={data.get('loading')} loaded={len(ids)} missing={sorted(required - ids)}"
        else:
            last = f"HTTP {status} {str(data)[:120]}"
        time.sleep(POLL)
    raise SystemExit(f"marmot-bootstrap: required plugins did not become ready within {TIMEOUT}s ({last})")


def ensure_reader_role() -> None:
    """Create/refresh marmot_reader in the shared EDW (idempotent).

    The role can only read. Password lives only in global.env and the catalog's
    encrypted source config; it never goes on a command line (psql reads the
    script from stdin).
    """
    pw = READER_PASSWORD.replace("'", "''")
    sql = f"""
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'marmot_reader') THEN
    CREATE ROLE marmot_reader LOGIN;
  END IF;
END $$;
ALTER ROLE marmot_reader WITH LOGIN PASSWORD '{pw}';
GRANT CONNECT ON DATABASE grocery TO marmot_reader;
GRANT CONNECT ON DATABASE postgres TO marmot_reader;
DO $$
DECLARE s text;
BEGIN
  FOR s IN SELECT nspname FROM pg_namespace
           WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema' LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO marmot_reader', s);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO marmot_reader', s);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I GRANT SELECT ON TABLES TO marmot_reader', s);
  END LOOP;
END $$;
"""
    try:
        proc = subprocess.run(
            ["docker", "exec", "-i", "postgres", "psql", "-U", POSTGRES_USER,
             "-d", "grocery", "-q", "-v", "ON_ERROR_STOP=1"],
            input=sql.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120,
        )
    except Exception as exc:
        raise SystemExit(f"marmot-bootstrap: cannot run psql for marmot_reader: {exc}")
    if proc.returncode != 0:
        err = proc.stderr.decode(errors="replace")[-400:]
        raise SystemExit(f"marmot-bootstrap: marmot_reader role setup failed: {err}")
    log("EDW reader role marmot_reader is present with SELECT on non-system schemas")


def desired_pipelines() -> list[dict]:
    postgres_cfg = {
        "host": "postgres",
        "port": 5432,
        "user": "marmot_reader",
        "password": READER_PASSWORD,
        "ssl_mode": "verify-full",
        "include_databases": True,
        "include_columns": True,
        "enable_metrics": True,
        "discover_foreign_keys": True,
        "exclude_system_schemas": True,
        "query_database": "grocery",
    }
    airflow_cfg = {
        "host": f"http://{IP}:{AIRFLOW_PORT}",
        "username": "admin",
        "password": AIRFLOW_PASSWORD,
        "discover_dags": True,
        "discover_tasks": True,
        "discover_datasets": False,
        "include_run_history": False,
    }
    dbt_cfg = {
        "target_path": "/dbt-target/grocery/target",
        "project_name": "grocery",
        "environment": "production",
        "include_manifest": True,
        "include_catalog": False,
        "include_run_results": True,
        "discover_models": True,
        "discover_sources": True,
        "discover_tests": False,
    }
    out = [
        {
            "name": "edw-postgres", "plugin_id": "postgresql", "config": postgres_cfg,
            "cron_expression": "0 4 * * *", "enabled": True, "queryable": False,
            "ingest_on_query": False,
            "description": "Grocery EDW PostgreSQL catalog (read-only marmot_reader)",
            "manifest": None,
        },
        {
            "name": "dbt-grocery", "plugin_id": "dbt", "config": dbt_cfg,
            "cron_expression": "30 4 * * *", "enabled": True, "queryable": False,
            "ingest_on_query": False,
            "description": "dbt grocery models and lineage from the airflow-worker target",
            "manifest": Path(STACKS) / "airflow/dbt/grocery/target/manifest.json",
        },
        {
            "name": "airflow-dags", "plugin_id": "airflow", "config": airflow_cfg,
            "cron_expression": "0 5 * * *", "enabled": True, "queryable": False,
            "ingest_on_query": False,
            "description": "Airflow DAGs from the web API",
            "manifest": None,
        },
    ]
    return out


def ensure_pipelines(token: str) -> list[str]:
    status, data = api("GET", "/api/v1/ingestion/schedules", token=token)
    if status != 200:
        raise SystemExit(f"marmot-bootstrap: cannot list schedules (HTTP {status}): {str(data)[:200]}")
    existing = {s.get("name"): s for s in (data.get("schedules") or []) if isinstance(s, dict)}
    summary: list[str] = []
    for p in desired_pipelines():
        manifest: Path | None = p.pop("manifest")
        if manifest is not None and not manifest.exists():
            log(f"skip {p['name']}: {manifest} not generated yet "
                "(will be created on a later start.sh run once the dbt DAG has run)")
            summary.append(f"{p['name']}: skipped (no dbt manifest yet)")
            continue
        current = existing.get(p["name"])
        if current:
            sid = current["id"]
            st, res = api("PUT", f"/api/v1/ingestion/schedules/{sid}", p, token=token)
            if st not in (200, 204):
                raise SystemExit(f"marmot-bootstrap: update {p['name']} failed (HTTP {st}): {str(res)[:200]}")
            summary.append(f"{p['name']}: updated ({sid})")
            continue
        st, res = api("POST", "/api/v1/ingestion/schedules", p, token=token)
        if st not in (200, 201):
            raise SystemExit(f"marmot-bootstrap: create {p['name']} failed (HTTP {st}): {str(res)[:200]}")
        sid = res.get("id") if isinstance(res, dict) else None
        if not sid:
            raise SystemExit(f"marmot-bootstrap: create {p['name']} returned no id: {str(res)[:200]}")
        st, trig = api("POST", f"/api/v1/ingestion/schedules/{sid}/trigger", {}, token=token)
        if st not in (200, 201, 202):
            raise SystemExit(f"marmot-bootstrap: trigger {p['name']} failed (HTTP {st}): {str(trig)[:200]}")
        summary.append(f"{p['name']}: created + first run triggered ({sid})")
        log(f"created pipeline {p['name']} and triggered its first crawl")
    return summary


def main() -> int:
    token, _ = login_after_ready()
    wait_for_plugins(token)
    ensure_reader_role()
    summary = ensure_pipelines(token)
    for line in summary:
        log(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
