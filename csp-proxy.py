"""CSP-adding reverse proxy for the data-lab surfaces with no header knob.

Why this exists: HomePage (Next.js, no middleware.ts in the image, no env knob),
CloudBeaver (Jetty, conf is ${VAR:default} HOCON with zero CSP references in the
whole product directory) and dbt-docs (`dbt docs serve` is a bare
http.server subclass) cannot be given a Content-Security-Policy by any config
they expose. Superset is deliberately NOT fronted by this -- it already serves a
strict upstream Flask-Talisman policy, and stacking a second one here would be
the "do both layers" mistake.

This is a header injector, plus a byte-for-byte tunnel for WebSocket upgrades.
The HTTP path proxies the request upstream unchanged and rewrites only response
headers, so it cannot alter a body or a status code -- the worst outcome of a
too-strict policy is a browser refusing a resource, which is why it can run in
report-only mode first without risk. The corollary burned this file once: a
proxy that does not decode a body MUST pass its Content-Encoding through
untouched, because the header is what tells the client the bytes are
compressed. See _HOP_BY_HOP. The WebSocket path exists because stripping
`Upgrade` silently downgrades a socket to a plain GET (CloudBeaver's /api/ws
answered 404 through the proxy and 101 directly); see _tunnel_websocket.

Deliberately minimal stdlib implementation: this stack already has a policy of
not adding bespoke infrastructure when a maintained one does the job, so if a
proxy is ever adopted for the estate this file should be deleted, not grown.
"""

from __future__ import annotations

import argparse
import http.client
import os
import select
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

# Per-surface policy. Verified against the real HTML served on CT106 dev,
# 2026-10-01: every asset on all three surfaces is self-hosted (HomePage 20
# origins, CloudBeaver 4, dbt-docs 1, all on the service's own host:port). No
# external CDN appears on any of them, so 'self' is the whole allowlist.
#
# script-src keeps 'unsafe-inline' on all three because each ships at least one
# inline <script> (HomePage 1, CloudBeaver 1, dbt-docs 4) and none has a nonce
# pipeline to replace it with. That is the documented residual weakness: it
# means an injected inline script still executes, so this policy constrains
# WHERE such a script may exfiltrate to (default-src 'self' + connect-src
# 'self') rather than whether it runs. Overridable per deployment.
_SURFACES: dict[str, dict[str, str]] = {
    "homepage": {
        "script-src": "'self' 'unsafe-inline'",
        "style-src": "'self' 'unsafe-inline'",
    },
    "cloudbeaver": {
        "script-src": "'self' 'unsafe-inline'",
        "style-src": "'self' 'unsafe-inline'",
    },
    "dbt-docs": {
        # dbt's docs UI is a React bundle with inline bootstrap scripts.
        "script-src": "'self' 'unsafe-inline'",
        "style-src": "'self' 'unsafe-inline'",
    },
    "marmot": {
        # Marmot (261220): self-hosted SvelteKit bundle. The login page probes
        # WebAssembly; without 'wasm-unsafe-eval' Chromium reports
        # script-src wasm-eval (the rest of the app loads fine).
        "script-src": "'self' 'unsafe-inline' 'wasm-unsafe-eval'",
        "style-src": "'self' 'unsafe-inline'",
    },
}

# Directives common to every surface here.
_COMMON = (
    "default-src 'self'",
    "base-uri 'self'",
    "object-src 'none'",
    "frame-ancestors 'self'",
    "form-action 'self'",
    "img-src 'self' data: blob:",
    "font-src 'self' data:",
    "connect-src 'self'",
    # Same reason as the Airflow plugin: a UI that builds a Worker from a blob:
    # URL is refused when worker-src is absent, because it falls back to
    # script-src. Cheap to allow, and it stops a policy from silently disabling
    # a feature in a single-page app.
    "worker-src 'self' blob:",
)

# Headers that must be re-injected on every response.
_EXTRA_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "X-Frame-Options": "SAMEORIGIN",
}

# Hop-by-hop headers that must not be copied from the upstream response
# (RFC 9110 7.6.1) -- copying them corrupts keep-alive framing.
#
# `content-encoding` and `content-length` are DELIBERATELY ABSENT. Neither is
# hop-by-hop, and this proxy relays the upstream body byte-for-byte without
# decoding it -- so it must relay the Content-Encoding that describes those
# bytes as well. Dropping it here (as an earlier version did, by lumping both
# into this set) shipped gzip bytes with no encoding label to every
# Accept-Encoding: gzip client: Homepage rendered as ~10 KB of mojibake on both
# slots while curl, which sends no Accept-Encoding, saw perfect HTML and every
# test that used http.client passed. Re-adding either name to this set is a
# regression, not a tidy-up.
_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}

# Request-side only: the length forwarded is the one `body` actually has, so the
# client's own value is dropped and http.client re-derives it.
_REQUEST_DROP = _HOP_BY_HOP | {"content-length"}


def build_policy(surface: str, report_only: bool) -> str:
    """Assemble the CSP for a named surface.

    `default-src 'self'` is correct regardless of the port a surface is
    reached on: CSP 'self' means same *origin* (scheme+host+port) as the
    document, and the policy is served from the same origin the browser loaded
    the page from, so the proxied assets match without a port being written in.
    """
    if surface not in _SURFACES:
        raise KeyError(f"unknown surface {surface!r}; known: {sorted(_SURFACES)}")
    overrides = _SURFACES[surface]
    directives = list(_COMMON) + [
        f"{directive} {value}" for directive, value in overrides.items()
    ]
    return "; ".join(directives)


class CspProxyHandler(BaseHTTPRequestHandler):
    """Proxy one request upstream, inject CSP, return the response."""

    protocol_version = "HTTP/1.1"
    server_version = "csp-proxy/1.0"

    # set by the server factory
    upstream_host: str = ""
    upstream_port: int = 0
    surface: str = ""
    report_only: bool = False

    def _policy_header(self) -> tuple[str, str]:
        policy = build_policy(self.surface, self.report_only)
        name = (
            "Content-Security-Policy-Report-Only"
            if self.report_only
            else "Content-Security-Policy"
        )
        return name, policy

    def _tunnel_websocket(self) -> None:
        """Relay a WebSocket upgrade end-to-end, adding the CSP to the 101.

        Why this exists: CloudBeaver opens `ws://<host>/api/ws` on load and keeps
        it open for the session. Without this, the request is forwarded as a
        plain GET (Upgrade is hop-by-hop and the HTTP path strips it), Jetty
        answers 404, and the browser reports

            WebSocket connection to 'ws://.../api/ws' failed: Error during
            WebSocket handshake: Unexpected response code: 404

        Measured with a real browser: direct 8978 -> 101 Switching Protocols,
        through the proxy -> 404. CloudBeaver still renders, so the breakage is
        silent — the same class as the HomePage Host-header trap, and the reason
        a header-only proxy is not automatically safe.

        The tunnel is deliberately dumb: replay the client's handshake headers
        (Host included, verbatim), read the upstream's response head, add the CSP
        to a 101, then shovel bytes both ways until either side closes. It does
        not parse frames and must not: a proxy that understands the protocol is
        a proxy that can corrupt it.
        """
        upstream = socket.create_connection(
            (self.upstream_host, self.upstream_port), timeout=30
        )
        try:
            lines = [f"{self.command} {self.path} HTTP/1.1"]
            for k, v in self.headers.items():
                if k.lower() in ("proxy-connection", "x-forwarded-for",
                                 "x-forwarded-proto", "x-forwarded-host"):
                    continue
                lines.append(f"{k}: {v}")
            lines.append(f"X-Forwarded-For: {self.client_address[0]}")
            lines.append(f"X-Forwarded-Host: {self.headers.get('Host', '')}")
            upstream.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1"))

            # Read the response head only. Anything after it belongs to the
            # socket stream and is relayed untouched.
            head = b""
            while b"\r\n\r\n" not in head:
                chunk = upstream.recv(4096)
                if not chunk:
                    break
                head += chunk
            if b"\r\n\r\n" not in head:
                self.send_error(502, "upstream closed during WebSocket handshake")
                return
            head, rest = head.split(b"\r\n\r\n", 1)

            head_lines = head.decode("latin-1").split("\r\n")
            status_line, resp_headers = head_lines[0], head_lines[1:]
            if " 101 " in status_line + " ":
                csp_name, policy = self._policy_header()
                resp_headers.extend(f"{k}: {v}" for k, v in _EXTRA_HEADERS.items())
                resp_headers.append(f"{csp_name}: {policy}")
            self.wfile.write(
                (status_line + "\r\n" + "\r\n".join(resp_headers) + "\r\n\r\n").encode("latin-1")
            )
            if rest:
                self.wfile.write(rest)
            self.wfile.flush()

            if " 101 " not in status_line + " ":
                # Not an upgrade after all — the response is complete, nothing
                # to tunnel.
                self.close_connection = True
                return

            self.close_connection = True
            client = self.connection
            while True:
                readable, _, _ = select.select([client, upstream], [], [], 300)
                if not readable:
                    break
                for sock in readable:
                    data = sock.recv(65536)
                    if not data:
                        return
                    (upstream if sock is client else client).sendall(data)
        finally:
            upstream.close()

    def _proxy(self) -> None:
        # WebSocket first: it is the one request shape this handler cannot treat
        # as request/response, and the HTTP path below would strip the Upgrade
        # headers and silently downgrade it (see _tunnel_websocket).
        if self.headers.get("Upgrade", "").lower() == "websocket":
            self._tunnel_websocket()
            return

        parsed = urlparse(self.path)
        # Preserve the original path + query verbatim; only re-point the host.
        upstream_path = self.path

        conn = http.client.HTTPConnection(
            self.upstream_host, self.upstream_port, timeout=120
        )
        # Strip hop-by-hop request headers, but keep the client's Host VERBATIM.
        # HomePage validates the whole Host header by exact string equality
        # against HOMEPAGE_ALLOWED_HOSTS (CT106 dev: "192.168.3.6,localhost,dev"),
        # measured: Host "192.168.3.6" -> 200, "192.168.3.6:80" -> 400,
        # "127.0.0.1:80" -> 400. Rewriting Host to "upstream:port" here is
        # therefore a 400 on every dashboard load -- this is the failure the
        # infra-dev skill warns about (HomePage host validation is exact-match,
        # port included, and its own healthcheck on localhost always passes, so
        # a broken dashboard still reads healthy). Forwarding it unchanged is
        # correct for every surface here, and X-Forwarded-Host carries the
        # original for anything that needs to know.
        headers = {
            k: v
            for k, v in self.headers.items()
            if k.lower() not in _REQUEST_DROP
        }
        headers["X-Forwarded-For"] = self.client_address[0]
        headers["X-Forwarded-Proto"] = "http"
        headers["X-Forwarded-Host"] = self.headers.get("Host", "")

        try:
            body = None
            length = self.headers.get("Content-Length")
            if length:
                body = self.rfile.read(int(length))
            conn.request(self.command, upstream_path, body=body, headers=headers)
            resp = conn.getresponse()
            # Server-Sent Events (261220, found on Marmot's UI, same class as
            # DbGate's /api/stream): resp.read() waits for EOF, which an SSE
            # stream never sends, so the browser never receives an event. Relay
            # SSE chunks as they arrive and end the body by closing the client
            # connection (no Content-Length). Every other response stays
            # buffered byte-for-byte as before.
            is_sse = "text/event-stream" in (resp.getheader("Content-Type") or "").lower()
            data = None if is_sse else resp.read()
        except Exception as exc:  # upstream down / timeout
            conn.close()
            # The error response carries the policy too. It costs nothing and it
            # keeps one invariant true for every response this proxy emits: if a
            # browser is talking to this surface, the answer is headered. A 502
            # during a slow `dbt docs generate` is the common case here (the
            # sidecar is up before its upstream is), and a surface that is only
            # sometimes headered is a surface whose verification cannot be
            # written as a simple assertion.
            self.send_response(502)
            csp_name, policy = self._policy_header()
            for k, v in _EXTRA_HEADERS.items():
                self.send_header(k, v)
            self.send_header(csp_name, policy)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            msg = f"upstream {self.upstream_host}:{self.upstream_port} failed: {exc}"
            payload = msg.encode()
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        try:
            self.send_response(resp.status, resp.reason)
            csp_name, policy = self._policy_header()
            upstream_length = None
            for k, v in resp.getheaders():
                lk = k.lower()
                if lk in _HOP_BY_HOP or lk == "content-security-policy":
                    continue
                if lk == "content-length":
                    # Not forwarded as-is: the length is re-stated below from the
                    # bytes actually written, so a chunked upstream (no length
                    # arriving here) and a compressed one both stay framed.
                    upstream_length = v
                    continue
                # Everything else goes through verbatim -- including
                # Content-Encoding, which describes the untouched body below.
                self.send_header(k, v)
            for k, v in _EXTRA_HEADERS.items():
                self.send_header(k, v)
            self.send_header(csp_name, policy)
            if self.command == "HEAD":
                # No body is written for HEAD; the upstream's declared length is
                # the only truthful value available, so echo it rather than "0".
                if upstream_length is not None:
                    self.send_header("Content-Length", upstream_length)
            elif is_sse:
                self.close_connection = True
                self.send_header("Connection", "close")
                self.send_header("Cache-Control", "no-cache")
            else:
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command == "HEAD":
                pass
            elif is_sse:
                while True:
                    try:
                        chunk = resp.read1(4096)
                    except Exception:
                        break
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    self.wfile.flush()
            else:
                self.wfile.write(data)
        finally:
            conn.close()

    do_GET = _proxy
    do_HEAD = _proxy
    do_POST = _proxy
    do_PUT = _proxy
    do_DELETE = _proxy
    do_PATCH = _proxy
    do_OPTIONS = _proxy

    def log_message(self, format, *a):  # noqa: A002 - stdlib param name
        sys.stderr.write("[csp-proxy] " + format % a + "\n")


def serve(
    surface: str,
    listen_port: int,
    upstream_host: str,
    upstream_port: int,
    report_only: bool = False,
) -> None:
    if surface not in _SURFACES:
        raise SystemExit(
            f"unknown surface {surface!r}; known: {sorted(_SURFACES)}"
        )
    handler = type(
        "BoundCspProxyHandler",
        (CspProxyHandler,),
        {
            "upstream_host": upstream_host,
            "upstream_port": upstream_port,
            "surface": surface,
            "report_only": report_only,
        },
    )
    httpd = ThreadingHTTPServer(("0.0.0.0", listen_port), handler)
    mode = "report-only" if report_only else "ENFORCED"
    print(
        f"[csp-proxy] {surface}: :{listen_port} -> {upstream_host}:{upstream_port} ({mode})",
        flush=True,
    )
    print(f"[csp-proxy] policy: {build_policy(surface, report_only)}", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--surface", required=True, choices=sorted(_SURFACES))
    ap.add_argument("--listen-port", type=int, required=True)
    ap.add_argument("--upstream-host", default="127.0.0.1")
    ap.add_argument("--upstream-port", type=int, required=True)
    ap.add_argument("--report-only", action="store_true")
    a = ap.parse_args()
    serve(
        a.surface,
        a.listen_port,
        a.upstream_host,
        a.upstream_port,
        report_only=a.report_only,
    )