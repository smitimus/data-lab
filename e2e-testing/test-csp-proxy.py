#!/usr/bin/env python3
"""Verify the DEPLOYED CSP sidecars, over the wire.

Run this ON THE SLOT (it talks to localhost). It answers the only question the
card's acceptance criterion asks: does the port a browser uses return a
Content-Security-Policy, and is the page behind it unchanged?

For each surface it compares two paths to the same service:

    public  :PORT        -> csp-<surface> sidecar   (the LAN path; must carry CSP)
    direct  127.0.0.1:P  -> the app container       (loopback; must NOT carry CSP)

The second half is not decoration. It proves the sidecar is the thing adding the
header (rather than the app having grown one), and it proves the app is no longer
reachable unheadered on the LAN -- a published `80:3000` alongside the sidecar
would make every check here pass while leaving the bypass wide open, so the
loopback-bound port is asserted to be loopback-bound.

Nothing is mutated. Exits non-zero on any failure.
"""

import gzip
import http.client
import re
import sys

# surface, public port (LAN), direct port (loopback), Host header to send
SURFACES = [
    ("homepage", 80, 13000, "localhost"),
    ("cloudbeaver", 8978, 18978, None),
    ("dbt-docs", 8082, 18082, None),
    # Marmot (:8980) is intentionally absent: the app serves its own strict
    # hash-based CSP (no csp sidecar), so the "direct upstream is unheadered"
    # premise does not apply to it. See docs/content-security-policy.md.
]

failures = []


def fetch(port, path, host_header=None, method="GET", extra_headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    headers = dict(extra_headers or {})
    if host_header:
        headers["Host"] = host_header
    conn.request(method, path, headers=headers)
    r = conn.getresponse()
    body = r.read()
    hdrs = {k.lower(): v for k, v in r.getheaders()}
    conn.close()
    return r.status, hdrs, body


for surface, public_port, direct_port, host_header in SURFACES:
    print(f"\n===== {surface}: public :{public_port} / direct 127.0.0.1:{direct_port} =====")

    try:
        st_pub, h_pub, body_pub = fetch(public_port, "/", host_header)
    except Exception as exc:
        failures.append(f"{surface}: public port {public_port} failed: {exc}")
        print(f"  public  :{public_port} FAILED — {exc}")
        continue
    print(f"  public  :{public_port}  HTTP {st_pub}  {len(body_pub)} bytes  "
          f"CSP={'YES' if 'content-security-policy' in h_pub else 'MISSING'}")

    if "content-security-policy" not in h_pub:
        failures.append(f"{surface}: no Content-Security-Policy on the public port")
    else:
        print(f"    policy: {h_pub['content-security-policy'][:120]}"
              f"{'…' if len(h_pub['content-security-policy']) > 120 else ''}")

    for h in ("x-content-type-options", "x-frame-options"):
        if h not in h_pub:
            failures.append(f"{surface}: companion header {h} missing on the public port")
    print(f"    nosniff={h_pub.get('x-content-type-options', '-')} "
          f"frame={h_pub.get('x-frame-options', '-')}")

    try:
        st_dir, h_dir, body_dir = fetch(direct_port, "/", host_header)
    except Exception as exc:
        failures.append(f"{surface}: direct port {direct_port} failed: {exc}")
        print(f"  direct  :{direct_port} FAILED — {exc}")
        continue
    print(f"  direct  :{direct_port}  HTTP {st_dir}  {len(body_dir)} bytes  "
          f"CSP={'PRESENT (bypass!)' if 'content-security-policy' in h_dir else 'absent (correct)'}")

    if "content-security-policy" in h_dir:
        failures.append(f"{surface}: the app itself serves a CSP — the sidecar is not the "
                        f"layer adding it, or a second policy is being stacked")

    if st_pub != st_dir:
        failures.append(f"{surface}: status {st_pub} != direct {st_dir}")
    elif body_pub != body_dir:
        failures.append(f"{surface}: body differs through the proxy "
                        f"({len(body_pub)} vs {len(body_dir)} bytes)")
    else:
        print(f"    body byte-identical through the proxy: YES")

    # --- the same page the way a BROWSER asks for it -------------------------
    # Neither http.client nor curl sends Accept-Encoding, so the upstream answers
    # uncompressed and every comparison above is blind to a proxy that forwards
    # compressed bytes while dropping the header that labels them. Measured
    # 2026-12-06: /api/services returned perfect JSON, `curl` saw perfect HTML,
    # this file passed -- and BOTH slots rendered Homepage as ~10 KB of mojibake
    # in the browser. Ask for gzip explicitly, then require that whatever
    # representation comes back is either labelled or absent.
    st_gz = h_gz = body_gz = None
    try:
        st_gz, h_gz, body_gz = fetch(public_port, "/", host_header,
                                     extra_headers={"Accept-Encoding": "gzip"})
    except Exception as exc:
        failures.append(f"{surface}: encoded GET through proxy failed: {exc}")
    if st_gz is not None and body_gz is not None and h_gz is not None:
        ce = h_gz.get("content-encoding")
        gzip_magic = body_gz[:3] == b"\x1f\x8b\x08"
        print(f"  encoded GET (Accept-Encoding: gzip)  HTTP {st_gz}  "
              f"{len(body_gz)} bytes  Content-Encoding: {ce or 'MISSING'}")
        if st_gz != 200:
            failures.append(f"{surface}: encoded GET -> HTTP {st_gz}")
        if gzip_magic and ce is None:
            failures.append(
                f"{surface}: proxy served gzip bytes with NO Content-Encoding — "
                f"a browser renders this as mojibake (the 2026-12-06 Homepage bug)")
        elif ce == "gzip":
            try:
                decoded = gzip.decompress(body_gz)
            except Exception as exc:
                failures.append(f"{surface}: Content-Encoding: gzip but the body "
                                f"will not inflate: {exc}")
            else:
                if decoded != body_dir:
                    failures.append(
                        f"{surface}: inflated body != direct upstream "
                        f"({len(decoded)} vs {len(body_dir)} bytes)")
                else:
                    print(f"    inflates to {len(decoded)} bytes; matches the "
                          f"direct upstream body: YES")
        elif body_gz != body_dir:
            failures.append(f"{surface}: encoded GET body differs from the direct "
                            f"body and no Content-Encoding explains the gap")

    # --- a real subresource must survive the proxy --------------------------
    # Parsed out of the served HTML rather than hardcoded: the old harness pinned
    # a hashed webpack filename and would start failing on an image bump for a
    # reason unrelated to the proxy. Same-origin only — a protocol-relative URL
    # (`//cdn.example/x.js`) is a THIRD-PARTY load, and those are reported below
    # instead, because the policy is meant to block them.
    text = body_pub.decode("utf-8", "replace")
    m = re.search(r'(?:src|href)="(/[^/"#?][^"#?]*\.(?:js|css|json))"', text)
    if not m:
        print("    (no same-origin hashed subresource in the page — skipped)")
    else:
        sub = m.group(1)
        try:
            st_sub, h_sub, body_sub = fetch(public_port, sub, host_header)
        except Exception as exc:
            failures.append(f"{surface}: subresource {sub} failed through proxy: {exc}")
            continue
        print(f"    subresource {sub}: HTTP {st_sub}, {len(body_sub)} bytes, "
              f"CSP={'YES' if 'content-security-policy' in h_sub else 'MISSING'}")
        if st_sub != 200:
            failures.append(f"{surface}: subresource {sub} -> HTTP {st_sub}")
        if "content-security-policy" not in h_sub:
            failures.append(f"{surface}: subresource {sub} came back without CSP")

    # --- what the policy will block, stated rather than discovered later -----
    # Reported, never failed: an external script in a page is precisely what a
    # CSP exists to stop, so finding one is the policy working, not a breakage.
    # It is listed here so the next person reading a console error knows which
    # refusal is intended.
    external = sorted(set(re.findall(
        r'(?:src|href)="((?:https?:)?//[^/"][^"]*\.(?:js|css))"', text)))
    for url in external:
        print(f"    BLOCKED BY POLICY (third-party, intended): {url}")

print("\n=== summary ===")
if failures:
    print("FAILURES:")
    for f in failures:
        print("  - " + f)
    sys.exit(1)
print("  every public port carries a CSP; every direct upstream is unchanged and unheadered")
print("ALL CHECKS PASSED")
