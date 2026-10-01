"""CSP middleware for the Airflow 3.x API server.

Airflow 3 removed the Flask webserver that carried Flask-Talisman, and its
airflow.cfg exposes no CSP key at all (only CORS), so there is no declarative
toggle to set. `create_app()` -> `init_middlewares(app)` is the supported seam,
so this adds a pure-ASGI header middleware there.

Why this file exists as a plugin rather than a monkeypatch: Airflow's plugin
manager loads plugins from ${AIRFLOW_HOME}/plugins, which this stack already
bind-mounts (${CONF}/airflow/plugins). That is a supported extension point, so
the policy is droppable and removable without editing Airflow's own code.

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
)

# script-src: 'self' + 'unsafe-inline' because the React bundle bootstraps with an
# inline script. There is no external origin to allow, so the only widening is
# inline execution -- which is what an injected <script> tag needs, so this is a
# partial mitigation, not a fix. Overridable so a nonce-based deployment can
# tighten it without editing this file.
_DEFAULT_SCRIPT_SRC = os.environ.get(
    "AIRFLOW__API__CSP_SCRIPT_SRC", "'self' 'unsafe-inline'"
)
# style-src needs 'unsafe-inline' unconditionally: React inline styles are used
# throughout the UI and there is no nonce plumbing in Airflow's asset pipeline.
_DEFAULT_STYLE_SRC = os.environ.get(
    "AIRFLOW__API__CSP_STYLE_SRC", "'self' 'unsafe-inline'"
)


def build_content_security_policy() -> str:
    """Assemble the CSP header value.

    Kept as a function so a test (and report-only mode) can call it without
    starting an app.
    """
    parts = list(_STRICT_DIRECTIVES)
    parts.append(f"script-src {_DEFAULT_SCRIPT_SRC}")
    parts.append(f"style-src {_DEFAULT_STYLE_SRC}")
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


def init_middlewares(app) -> None:  # noqa: D401 - Airflow calls this by name
    """Airflow plugin hook: called with the FastAPI app during startup."""
    app.add_middleware(ContentSecurityPolicyMiddleware, report_only=_report_only())