"""CSP middleware for the Airflow 3.x API server.

Airflow 3 removed the Flask webserver that carried Flask-Talisman, and its
airflow.cfg exposes no CSP key at all (only CORS), so there is no declarative
toggle to set. The supported seam is a plugin: `AirflowPlugin.fastapi_root_middlewares`
is collected by `plugins_manager.get_fastapi_plugins()` and applied to the real
FastAPI app by `airflow.api_fastapi.app.init_plugins()`. This file is therefore a
plugin *class*, loaded from ${AIRFLOW_HOME}/plugins (bind-mounted by the stack).

    ------------------------------------------------------------------------
    READ THIS BEFORE CHANGING THE SHAPE OF THIS FILE.

    The first version of this plugin exported a module-level function called
    `init_middlewares(app)` and claimed Airflow called it as a plugin hook.
    That was wrong, and the test that "proved" it only passed because the test
    called `app.add_middleware(...)` itself -- it never exercised plugin
    discovery, so it would have passed with the plugin absent entirely.

    `init_middlewares` is AIRFLOW'S OWN internal function (airflow/api_fastapi/
    app.py). Its body adds JWTRefreshMiddleware, the auth manager's middlewares,
    GZipMiddleware and HttpAccessLogMiddleware. It iterates no plugins, so a
    same-named function in a plugin module is never called by anything.

    The only thing that reaches the app from a plugin is
    `fastapi_root_middlewares`. Verified against airflow 3.3.0 in the live
    image, not inferred: `get_fastapi_plugins()` extends from
    `plugin.fastapi_root_middlewares`, and `init_plugins()` feeds each entry's
    `middleware`/`args`/`kwargs` to `app.add_middleware()`.

    The harness `e2e-testing/test-airflow-csp.py` now builds the app through
    the real plugin folder so this class of mistake fails the test.
    ------------------------------------------------------------------------

The policy is deliberately NOT a naive "default-src 'self'". Airflow's UI ships
inline <script> blocks and inline styles, so style-src needs 'unsafe-inline'
and script-src needs 'unsafe-inline' too (verified against the served HTML on
CT106 dev, 2026-10-01: 0 external origins, all assets self-hosted under :8080).
'unsafe-inline' in script-src is a real weakening, so it is opt-out-able via
AIRFLOW__API__CSP_SCRIPT_SRC for a deployment that can move to nonces, and the
weakening is recorded here rather than left implicit.

frame-ancestors is set (not X-Frame-Options alone) because X-Frame-Options has
no 'allow-same-origin' nuance and is ignored by modern browsers when a CSP
frame-ancestors is present; the older header is still emitted for old clients.
"""

from __future__ import annotations

import os

from airflow.plugins_manager import AirflowPlugin
from starlette.middleware.base import BaseHTTPMiddleware

# Directives that add defence without risking the UI. Kept separate from the
# two that carry a real weakening (script-src/style-src) so a deployment can
# reason about the trade-off in one place.
_STRICT_DIRECTIVES: tuple[str, ...] = (
    "default-src 'self'",
    "base-uri 'self'",
    "object-src 'none'",
    "frame-ancestors 'self'",
    "form-action 'self'",
    "img-src 'self' data: blob:",
    "font-src 'self' data:",
    "connect-src 'self'",
    # worker-src is not optional here. Airflow's UI builds a Web Worker from a
    # blob: URL (observed in a real browser on 2026-11-16: "Creating a worker
    # from 'blob:http://host:8080/<uuid>' violates the following Content
    # Security Policy directive: script-src 'self' 'unsafe-inline'"). Without
    # this line worker-src falls back to script-src, which does not list blob:,
    # so the worker is refused and whatever feature uses it breaks. Superset's
    # own Talisman policy carries the same directive for the same reason.
    "worker-src 'self' blob:",
)


def _script_src() -> str:
    return os.environ.get("AIRFLOW__API__CSP_SCRIPT_SRC", "'self' 'unsafe-inline'")


def _style_src() -> str:
    return os.environ.get("AIRFLOW__API__CSP_STYLE_SRC", "'self' 'unsafe-inline'")


def build_content_security_policy() -> str:
    """Assemble the CSP header value.

    Kept as a function so a test (and report-only mode) can call it without
    starting an app. Read from the environment at call time rather than import
    time so a test can flip the knobs without a fresh interpreter.
    """
    parts = list(_STRICT_DIRECTIVES)
    parts.append(f"script-src {_script_src()}")
    parts.append(f"style-src {_style_src()}")
    return "; ".join(parts)


class ContentSecurityPolicyMiddleware(BaseHTTPMiddleware):
    """Attach a CSP (and companion hardening headers) to every response.

    Header-only, so it cannot alter a response body or status: the worst case
    from a bad policy is a browser refusing a resource, never a broken API
    response. That containment is the reason this is safe to add to a live API
    server without a report-only phase.
    """

    def __init__(self, app, report_only: bool = False):
        super().__init__(app)
        self._report_only = report_only

    async def dispatch(self, request, call_next):
        response = await call_next(request)
        headers = response.headers
        policy = build_content_security_policy()
        name = (
            "Content-Security-Policy-Report-Only"
            if self._report_only
            else "Content-Security-Policy"
        )
        headers[name] = policy
        # The companion headers CSP depends on to be meaningful. Only set what
        # is absent, so an app that already sets them keeps its own values.
        headers.setdefault("X-Content-Type-Options", "nosniff")
        headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        headers.setdefault("X-Frame-Options", "SAMEORIGIN")
        return response


def _report_only() -> bool:
    return os.environ.get("AIRFLOW__API__CSP_REPORT_ONLY", "false").lower() in (
        "true",
        "1",
        "yes",
    )


class ContentSecurityPolicyPlugin(AirflowPlugin):
    """Airflow plugin: contribute the CSP middleware to the API server's app.

    `name` is mandatory -- AirflowPlugin.validate() rejects a nameless plugin.
    """

    name = "content_security_policy"

    fastapi_root_middlewares = [
        {
            "name": "content_security_policy",
            "middleware": ContentSecurityPolicyMiddleware,
            "kwargs": {"report_only": _report_only()},
        }
    ]
