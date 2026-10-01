#!/usr/bin/env python3
"""Verify the CSP middleware inside the REAL Airflow 3.3 image (report-only).

Loads the plugin, builds the actual FastAPI app the way Airflow does, and
asserts the header lands on real responses. No deployment, no mutation.

Piped into: docker exec -i airflow-apiserver python -
"""

import sys

sys.path.insert(0, "/tmp/cspcheck")

print("=== 1. import the plugin from the mount point plugins use ===")
from airflow_csp_plugin import (  # noqa: E402
    ContentSecurityPolicyMiddleware,
    build_content_security_policy,
)

print("=== 2. the policy it builds ===")
policy = build_content_security_policy()
print("  " + policy)

assert "default-src 'self'" in policy, "missing default-src"
assert "object-src 'none'" in policy, "missing object-src"
assert "frame-ancestors 'self'" in policy, "missing frame-ancestors"
assert "script-src" in policy, "missing script-src"
assert "'unsafe-inline'" in policy, "style/script inline allowance lost"
print("  [directives present]")

print("\n=== 3. build the REAL airflow app and attach the middleware ===")
from airflow.api_fastapi.app import create_app  # noqa: E402

app = create_app()
app.add_middleware(ContentSecurityPolicyMiddleware, report_only=True)
print(f"  app built: {type(app).__name__}, middleware stack updated")

print("\n=== 4. drive it with starlette TestClient (real ASGI round trip) ===")
from starlette.testclient import TestClient  # noqa: E402

client = TestClient(app, raise_server_exceptions=False)

for path in ("/health", "/api/v2/monitor/health", "/login", "/api/v2/dags"):
    r = client.get(path)
    ro = r.headers.get("Content-Security-Policy-Report-Only")
    en = r.headers.get("Content-Security-Policy")
    xcto = r.headers.get("X-Content-Type-Options")
    xfo = r.headers.get("X-Frame-Options")
    print(
        f"  {path:<28} HTTP {r.status_code:<4} "
        f"report-only={'YES' if ro else 'no':<4} enforced={'YES' if en else 'no':<4} "
        f"nosniff={'YES' if xcto else 'no':<4} frame={xfo}"
    )
    assert ro, f"report-only CSP missing on {path}"
    assert xcto == "nosniff", f"nosniff missing on {path}"
    assert xfo == "SAMEORIGIN", f"X-Frame-Options missing on {path}"

print("\n=== 5. body is untouched (header-only change) ===")
r = client.get("/login")
print(f"  /login body length: {len(r.content)} bytes, content-type {r.headers.get('content-type')}")
assert len(r.content) > 0, "middleware damaged the response body"

print("\n=== 6. enforced mode emits the right header name ===")
app2 = create_app()
app2.add_middleware(ContentSecurityPolicyMiddleware, report_only=False)
c2 = TestClient(app2, raise_server_exceptions=False)
r2 = c2.get("/health")
print("  Content-Security-Policy:", r2.headers.get("Content-Security-Policy"))
print("  Report-Only header present:", bool(r2.headers.get("Content-Security-Policy-Report-Only")))
assert r2.headers.get("Content-Security-Policy") == policy, "enforced header mismatch"
assert not r2.headers.get("Content-Security-Policy-Report-Only"), "report-only leaked into enforced mode"

print("\n=== 7. env override path works (for a nonce-based future deploy) ===")
import os  # noqa: E402

os.environ["AIRFLOW__API__CSP_SCRIPT_SRC"] = "'self' 'nonce-abc123'"
for mod in [m for m in list(sys.modules) if m == "airflow_csp_plugin"]:
    del sys.modules[mod]
from airflow_csp_plugin import build_content_security_policy as rebuild  # noqa: E402

print("  " + rebuild())
assert "nonce-abc123" in rebuild(), "env override ignored"

print("\nALL CHECKS PASSED")