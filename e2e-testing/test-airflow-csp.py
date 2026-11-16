#!/usr/bin/env python3
"""Verify the Airflow CSP plugin inside the REAL Airflow 3.3 image.

Piped into: docker exec -i airflow-apiserver python -
(the plugin source must be staged at $CSP_PLUGIN, default /tmp/cspcheck/csp_middleware.py)

This harness exists because the FIRST version of it did not test what it claimed.
It imported the plugin module by hand, called `app.add_middleware(...)` itself and
asserted the header appeared -- which proves the middleware class works, but says
NOTHING about whether Airflow ever loads the plugin. The shipped plugin exported
`init_middlewares(app)`; Airflow's own `init_middlewares()` is internal and never
calls a plugin function of that name, so the header would never have appeared on
the live server while this harness printed ALL CHECKS PASSED.

So the check now goes through the REAL discovery path:

  plugin file -> AIRFLOW__CORE__PLUGINS_FOLDER -> plugins_manager -> AirflowPlugin
  -> fastapi_root_middlewares -> init_plugins() -> app.add_middleware()

If the plugin's shape regresses to a non-plugin module, step 2 fails.
"""

import importlib.util
import os
import shutil
import sys
import tempfile

PLUGIN_SRC = os.environ.get("CSP_PLUGIN", "/tmp/cspcheck/csp_middleware.py")
if not os.path.exists(PLUGIN_SRC):
    sys.exit(f"plugin not found at {PLUGIN_SRC} — stage it there or set $CSP_PLUGIN")

# A scratch plugins folder containing ONLY our plugin, so discovery cannot be
# satisfied by some other file already present in the real plugins dir.
plugins_dir = tempfile.mkdtemp(prefix="csp-plugins-")
plugin_path = os.path.join(plugins_dir, "csp_middleware.py")
shutil.copy(PLUGIN_SRC, plugin_path)

# MUST be set before airflow is imported: conf is read at import time.
os.environ["AIRFLOW__CORE__PLUGINS_FOLDER"] = plugins_dir
os.environ.pop("AIRFLOW__API__CSP_REPORT_ONLY", None)
os.environ.pop("AIRFLOW__API__CSP_SCRIPT_SRC", None)

print(f"=== 1. plugins folder staged: {plugins_dir} ===")
print(f"    contents: {sorted(os.listdir(plugins_dir))}")

print("\n=== 2. Airflow discovers an AirflowPlugin in it ===")
from airflow.plugins_manager import get_fastapi_plugins  # noqa: E402

fastapi_apps, root_middlewares = get_fastapi_plugins()
print(f"    fastapi_apps: {len(fastapi_apps)}  root_middlewares: {len(root_middlewares)}")
for m in root_middlewares:
    print(f"    entry: name={m.get('name')!r} cls={m.get('middleware')} kwargs={m.get('kwargs')}")
assert root_middlewares, (
    "Airflow found NO fastapi_root_middlewares — the plugin is not a loadable "
    "AirflowPlugin subclass (this is exactly the bug this harness exists for)"
)
names = [m.get("name") for m in root_middlewares]
assert "content_security_policy" in names, f"our middleware is not in {names}"

print("\n=== 3. build the REAL airflow app (plugin loaded by init_plugins) ===")
from airflow.api_fastapi.app import create_app  # noqa: E402

app = create_app()
print(f"    app built: {type(app).__name__}")

print("\n=== 4. drive it with starlette TestClient (real ASGI round trip) ===")
from starlette.testclient import TestClient  # noqa: E402

client = TestClient(app, raise_server_exceptions=False)

for path in ("/health", "/api/v2/monitor/health", "/login", "/api/v2/dags"):
    r = client.get(path)
    csp = r.headers.get("Content-Security-Policy")
    ro = r.headers.get("Content-Security-Policy-Report-Only")
    xcto = r.headers.get("X-Content-Type-Options")
    xfo = r.headers.get("X-Frame-Options")
    print(
        f"  {path:<28} HTTP {r.status_code:<4} "
        f"csp={'YES' if csp else 'no':<4} report-only={'YES' if ro else 'no':<4} "
        f"nosniff={'YES' if xcto else 'no':<4} frame={xfo}"
    )
    assert csp, f"enforced CSP missing on {path} (the plugin did not reach the app)"
    assert not ro, f"report-only header leaked in enforced mode on {path}"
    assert xcto == "nosniff", f"nosniff missing on {path}"
    assert xfo == "SAMEORIGIN", f"X-Frame-Options missing on {path}"

print("\n=== 5. the auth-rejecting path is covered too ===")
r = client.get("/api/v2/dags")
print(f"  /api/v2/dags -> HTTP {r.status_code}, "
      f"csp={'YES' if r.headers.get('Content-Security-Policy') else 'no'}")
assert r.status_code in (401, 403), f"expected an auth rejection, got {r.status_code}"
assert r.headers.get("Content-Security-Policy"), "CSP missing on the 401 response"

print("\n=== 6. body untouched (header-only change) ===")
r = client.get("/login")
print(f"  /login body: {len(r.content)} bytes, content-type {r.headers.get('content-type')}")
assert r.status_code == 200 and len(r.content) > 0, "login page did not render"

print("\n=== 7. policy contents ===")
policy = client.get("/health").headers["Content-Security-Policy"]
print("  " + policy)
for needle in ("default-src 'self'", "object-src 'none'", "frame-ancestors 'self'",
               "form-action 'self'", "script-src", "style-src", "worker-src 'self' blob:"):
    assert needle in policy, f"policy is missing {needle!r}"

print("\n=== 8. report-only mode emits the -Report-Only header name ===")
from fastapi import FastAPI  # noqa: E402

spec = importlib.util.spec_from_file_location("csp_plugin_probe", plugin_path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

mini = FastAPI()
mini.add_middleware(mod.ContentSecurityPolicyMiddleware, report_only=True)


@mini.get("/probe")
def _probe():  # pragma: no cover - exercised through TestClient
    return {"ok": True}


mr = TestClient(mini).get("/probe")
print(f"  /probe report-only={'YES' if mr.headers.get('Content-Security-Policy-Report-Only') else 'no'} "
      f"enforced={'YES (wrong!)' if mr.headers.get('Content-Security-Policy') else 'absent (correct)'}")
assert mr.headers.get("Content-Security-Policy-Report-Only"), "report-only header missing"
assert not mr.headers.get("Content-Security-Policy"), "enforced header leaked in report-only mode"

print("\n=== 9. policy is env-overridable (nonce-ready) ===")
os.environ["AIRFLOW__API__CSP_SCRIPT_SRC"] = "'self' 'nonce-abc123'"
rebuilt = mod.build_content_security_policy()
print(f"  {rebuilt}")
assert "'nonce-abc123'" in rebuilt, "env override did not reach the policy"

shutil.rmtree(plugins_dir, ignore_errors=True)
print("\nALL CHECKS PASSED")
