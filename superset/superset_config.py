import os

# Secret key — override via env var in production
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "change-me-in-env")

# Metadata database (where Superset stores dashboards, charts, users)
SQLALCHEMY_DATABASE_URI = (
    f"postgresql://{os.environ.get('POSTGRES_USER', 'postgres')}"
    f":{os.environ.get('POSTGRES_PASSWORD', 'postgres')}"
    f"@postgres:5432/superset"
)

# Allow all features useful for a demo
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "DASHBOARD_NATIVE_FILTERS_SET": True,
    "GLOBAL_ASYNC_QUERIES": False,
}

# ── CSRF ─────────────────────────────────────────────────────────────────────
# This instance is published to the LAN on ${IP}:8088 and is the front door to
# SQL Lab, so CSRF is ON (t_fe20cb78). Upstream ships WTF_CSRF_ENABLED = True
# (superset/config.py); the stack used to override it to False with the comment
# "Disable CSRF for local dev", which stopped being true the day the instance
# was published. An earlier comment justifying the exemption by "local dev" has
# been removed on purpose: the deployment it described is not the deployment.
WTF_CSRF_ENABLED = True

# CSRF defends against a *browser* being made to send an ambient-authority
# request (the session cookie) from a page the user did not intend to visit.
# A request that authenticates with `Authorization: Bearer <jwt>` has no such
# ambient authority: the header cannot be attached cross-site without CORS
# approval, so there is nothing for an attacker to ride. Every caller in this
# repo that drives Superset programmatically does exactly that — it posts to
# /api/v1/security/login for a bearer token and then sets Authorization on
# /api/v1 (superset/setup.py, the create_*_dashboard.py seeds,
# _superset_dataset_metadata.py, install.sh, airflow/dags/export_exec_report.py,
# reporting/schedule_exec_report.py) — and ALL of those are rejected with
# 400 "The CSRF token is missing." under a blanket protection, because upstream's
# WTF_CSRF_EXEMPT_LIST covers only four legacy view endpoints and not /api/v1.
#
# So the exemption is scoped to exactly that one credential class. Cookie
# sessions keep full enforcement, which is the case CSRF actually exists for.
#
# Installed here, on the class, because superset_config.py is exec'd before
# Superset's initialization.configure_wtf() calls csrf.init_app() — which is
# what registers the bound method as a before_request handler. Patching
# CSRFProtect.protect at the class level therefore lands before init_app
# captures it; patching the instance afterwards would be too late.
try:
    from flask_wtf.csrf import CSRFProtect

    _superset_csrf_protect = CSRFProtect.protect

    def _protect(self):
        from flask import request

        auth = request.headers.get("Authorization", "")
        # A JWT is three dot-separated segments; anything else is not a token.
        if auth[:7].lower() == "bearer " and len(auth.split(None, 1)[1].split(".")) == 3:
            return None
        return _superset_csrf_protect(self)

    CSRFProtect.protect = _protect
except Exception:  # pragma: no cover - flask_wtf missing: fall back to upstream
    pass

# ── Session cookie hardening ─────────────────────────────────────────────────
# The same "local dev" assumption left the session cookie unhardened. Read off
# the RUNNING app on dev, 2026-10-01, before this block existed:
#   SESSION_COOKIE_SECURE=False  HTTPONLY=True  SAMESITE='Lax'
# HTTPONLY already matched the upstream default, so it is set explicitly here to
# make the intent survive a future upstream change.
SESSION_COOKIE_HTTPONLY = True

# SESSION_COOKIE_SECURE would make the browser refuse the cookie over plain
# HTTP — and this instance is served on http://${IP}:8088 with no TLS
# terminator. Setting it True here would log every browser out and break the
# DOM gate, so it stays False on the LAN-http deployment and is left as an
# explicit, documented decision rather than an omission. Revisit when this
# instance is published behind https (then set True and SESSION_COOKIE_SAMESITE
# becomes safe to raise to "Strict").
SESSION_COOKIE_SECURE = False
SESSION_COOKIE_SAMESITE = "Lax"

# Row limit for SQL Lab queries
SQL_MAX_ROW = 100000
DISPLAY_MAX_ROW = 10000

# Allow longer query timeouts (useful for large mart queries)
SQLLAB_TIMEOUT = 300
SUPERSET_WEBSERVER_TIMEOUT = 300
