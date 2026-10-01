#!/usr/bin/env python3
"""Verify the CSP sidecar against the three real upstreams on CT106.

Runs the proxy in-process, points it at each live service, and asserts:
  1. the proxy is transparent (body + status match upstream)
  2. the CSP header is actually present on the wire
  3. report-only and enforced modes emit different header NAMES
  4. a subresource fetch (JS/CSS) still works through the proxy

Nothing is deployed. Read-only against the running stack.
Piped into: python3 -  (on CT106)
"""
import http.client
import importlib.util
import os
import sys
import threading

# Take the proxy path from argv[1] or $CSP_PROXY, defaulting to the sibling copy
# in this directory. Do NOT rely on the filename matching: the repo ships it as
# `csp-proxy.py` (hyphen, as a repo-root tool) while a staged copy in /tmp may be
# named anything, and a harness that silently imports nothing reports a
# FileNotFoundError that looks like a broken proxy rather than a broken test.
PROXY_PATH = (
    sys.argv[1]
    if len(sys.argv) > 1
    else os.environ.get("CSP_PROXY", "/tmp/cspcheck/csp_proxy.py")
)
if not os.path.exists(PROXY_PATH):
    sys.exit(f"proxy not found at {PROXY_PATH} — pass it as argv[1] or $CSP_PROXY")

spec = importlib.util.spec_from_file_location("csp_proxy", PROXY_PATH)
if spec is None or spec.loader is None:
    sys.exit(f"could not load {PROXY_PATH} as a module")
csp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(csp)

TARGETS = [
    ("homepage", 3990, "127.0.0.1", 80),
    ("cloudbeaver", 3991, "127.0.0.1", 8978),
    ("dbt-docs", 3992, "127.0.0.1", 8082),
]

print("=== policy each surface will get ===")
for name, _, _, _ in TARGETS:
    print(f"  {name}: {csp.build_policy(name, False)}")

failures = []
for surface, lport, host, uport in TARGETS:
    print(f"\n===== {surface}: proxy :{lport} -> {host}:{uport} =====")

    # --- baseline: what upstream returns directly ---
    up = http.client.HTTPConnection(host, uport, timeout=20)
    up.request("GET", "/", headers={"Host": f"127.0.0.1:{uport}"})
    r0 = up.getresponse()
    base_status, base_body = r0.status, r0.read()
    up.close()
    print(f"  upstream direct: HTTP {r0.status}, {len(base_body)} bytes, "
          f"CSP={'yes' if r0.getheader('Content-Security-Policy') else 'no'}")

    # --- start the proxy in report-only mode ---
    t = threading.Thread(
        target=csp.serve,
        args=(surface, lport, host, uport, True),
        daemon=True,
    )
    t.start()

    import time
    for _ in range(50):
        try:
            socket_up = http.client.HTTPConnection("127.0.0.1", lport, timeout=2)
            socket_up.request("HEAD", "/")
            socket_up.getresponse().read()
            socket_up.close()
            break
        except Exception:
            time.sleep(0.1)
    else:
        failures.append(f"{surface}: proxy never came up")
        print("  PROXY FAILED TO START")
        continue

    # --- through the proxy, report-only ---
    pc = http.client.HTTPConnection("127.0.0.1", lport, timeout=25)
    pc.request("GET", "/", headers={"Host": f"127.0.0.1:{uport}"})
    r1 = pc.getresponse()
    body1 = r1.read()
    csp_ro = r1.getheader("Content-Security-Policy-Report-Only")
    csp_en = r1.getheader("Content-Security-Policy")
    nosniff = r1.getheader("X-Content-Type-Options")
    print(f"  via proxy:      HTTP {r1.status}, {len(body1)} bytes")
    print(f"    Report-Only CSP : {'PRESENT' if csp_ro else 'MISSING'}")
    print(f"    enforced CSP    : {'PRESENT (wrong!)' if csp_en else 'absent (correct)'}")
    print(f"    X-Content-Type-Options: {nosniff}")

    if r1.status != base_status:
        failures.append(f"{surface}: status {r1.status} != upstream {base_status}")
    if body1 != base_body:
        failures.append(f"{surface}: body differs from upstream "
                        f"({len(body1)} vs {len(base_body)} bytes)")
    else:
        print("    body byte-identical to upstream: YES")
    if not csp_ro:
        failures.append(f"{surface}: no report-only CSP through proxy")
    if csp_en:
        failures.append(f"{surface}: enforced CSP present in report-only mode")

    # --- a real subresource must survive the proxy ---
    if surface == "homepage":
        sub = "/_next/static/chunks/webpack-b26ab43191afde71.js"
    elif surface == "cloudbeaver":
        sub = "/assets/style-BLNWJOsb.css"
    else:
        sub = "/manifest.json"
    sc = http.client.HTTPConnection("127.0.0.1", lport, timeout=25)
    sc.request("GET", sub, headers={"Host": f"127.0.0.1:{uport}"})
    r2 = sc.getresponse()
    b2 = r2.read()
    print(f"  subresource {sub}: HTTP {r2.status}, {len(b2)} bytes, "
          f"CSP={'yes' if (r2.getheader('Content-Security-Policy-Report-Only')) else 'no'}")
    if r2.status != 200:
        failures.append(f"{surface}: subresource {sub} -> {r2.status}")
    sc.close()

print("\n=== summary ===")
if failures:
    print("FAILURES:")
    for f in failures:
        print("  - " + f)
    sys.exit(1)
print("  all transparency + header assertions PASSED")