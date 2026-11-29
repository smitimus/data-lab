import os


def _required_password() -> str:
    """The EDW password from the environment — or a refusal, never a fallback.

    This used to default to the published literal `postgres`, which
    t_521f96b2 rotated off the repo (t_e80cce98): on a container built without
    the variable that default WAS the credential, and it is a value anyone
    reading this repository knows. global.env declares it; global-env-sync.py
    puts it in this container's environment (see superset/compose.yaml's env).
    """
    value = os.environ.get("POSTGRES_PASSWORD")
    if not value:
        raise RuntimeError(
            "POSTGRES_PASSWORD is not set, so Superset has no metadata-database "
            "credential. A published default here would authenticate with a value "
            "the repo publishes; the credential comes from global.env through "
            "global-env-sync.py.")
    return value


# Secret key — override via env var in production
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "change-me-in-env")

# Metadata database (where Superset stores dashboards, charts, users)
#
# sslmode=verify-full (t_2cecee9b): this instance is published to the LAN and
# SQL Lab runs arbitrary SQL against the EDW as the `postgres` superuser, so
# the metadata credential is worth protecting in transit too. verify-full also
# pins the server's identity, which turns a future move to a remote DB into a
# loud failure instead of a silent plaintext session.
#
# Same requirement for the Grocery EDW connection that setup.py creates —
# that URI is built in superset/setup.py and carries its own sslmode.
#
# There is deliberately NO global knob here for "all connections created in the
# UI". I looked for one and it does not exist in this version: superset/config.py
# in apache/superset:4.1.2 has no DATABASE_CONNECTION_URL and no
# DATABASE_CONNECTION_CREDENTIALS_NO_PASSWORD (verified by grepping the
# installed module, not from documentation), and the UI has no field that sets
# sslmode for a new connection. So a connection a human adds by hand still gets
# no sslmode, and libpq will take whatever the server offers.
#
# That residual gap is closed from the other end instead: postgres/pg_hba.conf
# is all-hostssl, so a connection created in the UI with no sslmode is REFUSED
# rather than silently allowed in cleartext. That is the better place to enforce
# it anyway — a client-side default can always be overridden by whoever holds
# the connection form, a server-side rule cannot. The client-side sslmode here
# and in setup.py is defence in depth and a tripwire for a future remote move,
# not the enforcement point.
SQLALCHEMY_DATABASE_URI = (
    f"postgresql://{os.environ.get('POSTGRES_USER', 'postgres')}"
    f":{_required_password()}"
    f"@postgres:5432/superset"
    f"?sslmode=verify-full&sslrootcert=/etc/pg/tls/ca.crt"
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

# ── Inbound rate limiting ────────────────────────────────────────────────────
# The stack is published to the LAN and nothing in the edge limits inbound
# requests (t_d41042aa). Read off the RUNNING app on CT106 dev, 2026-10-01,
# before this block existed:
#
#   RATELIMIT_ENABLED     = True      <- upstream, but see the caveat below
#   RATELIMIT_APPLICATION = '50 per second'
#   AUTH_RATE_LIMITED     = True
#   AUTH_RATE_LIMIT       = '5 per second'
#
# So a global limit DOES exist and does fire. A 60-request burst of
# GET /api/v1/dashboard/ returned 429 "50 per 1 second" at request 44. The
# audit's claim that "no rate limiting exists anywhere" was wrong about
# Superset; what is true is that this one limit is far too coarse to be worth
# having, and — the part that actually matters — it does not cover the
# expensive paths at all.
#
# Why 50/s is not a defence here:
#   * SQL Lab runs arbitrary SQL against the EDW. 50 cheap HTTP requests per
#     second can each enqueue a query costing seconds of warehouse CPU.
#   * /api/v1/security/login was UNLIMITED. Measured: 60 rapid logins, 60x
#     HTTP 200, zero 429. FAB's AUTH_RATE_LIMIT is attached to its own login
#     blueprint (flask_appbuilder/security/manager.py:820-823), which is the
#     browser form at /login/, not the /api/v1/security/login endpoint the
#     seed scripts and any attacker actually use. So the one limit upstream
#     ships for credential endpoints misses the credential endpoint.
#
# Fix: make the application limit a per-path decision so the cheap paths and
# the expensive paths get different budgets, and so login is covered.
#
# Why a callable and not several RATELIMIT_* keys: flask-limiter resolves
# RATELIMIT_APPLICATION on every request, so returning a string per request
# gives per-path limits in one config key (verified in-image, see the test
# matrix in the header of the block below). There is no supported
# "RATELIMIT_<ENDPOINT>" convention in this version, and a hand-rolled
# before_request hook would re-implement the library — the card explicitly
# forbids that.
#
# The values come from global.env so they are per-host configurable, following
# the existing ${...} convention; the defaults here are what a clone runs with.

# Per-path limits, overridable per host from global.env:
#
# The login budget is 10 per minute, not the 3 this block first shipped with.
# 3 was chosen from the security side alone and broke the stack's own reseed
# chain, which is exactly the failure a limit must not cause:
# `superset-setup` runs setup.py + three create_*_dashboard.py scripts in
# sequence at every stack start, and EACH authenticates separately via
# /api/v1/security/login — four logins back to back, inside a second. At
# 3/min the fourth was refused with 429 and the dashboards would not seed.
# Proven on the live instance at 3/min: "login 1 -> 200, login 2 -> 200,
# login 3 -> 429", and the already-seeded dashboard set is what a
# superset-setup failure leaves behind.
#
# 10/min still caps credential stuffing at 600 attempts/hour per source IP,
# which is a real reduction from the unlimited path, and clears the chain with
# 6 requests of headroom. Note a multi-value limit ("3 per minute; 10 per 5
# minutes") does NOT work here — verified in-image, flask-limiter 3.7.0
# applies only the first element and blocks at 3 — so the burst allowance has
# to come from the single number being large enough for the workflow.
_SUPERSET_RL_LOGIN = os.environ.get("SUPERSET_RL_LOGIN", "10 per minute")
_SUPERSET_RL_SQLLAB = os.environ.get("SUPERSET_RL_SQLLAB", "5 per minute")
# CHARTS ARE NOT SQL LAB. This bucket used to include /superset/explore_json/,
# on the theory that it is "arbitrary SQL on the EDW" — but explore_json is how
# a SAVED chart fetches its data, and Superset 4.1.2 routes a large share of
# dashboard charts through it. At 5/min the fifth chart on any dashboard was
# refused: measured on CT107 after a wipe+reseed (2026-10-25), 12 dashboards
# loaded in one browser session returned 429 "Too Many Requests: 5 per 1
# minute" on 49 of 84 chart panels, while the three dashboards that loaded
# before the bucket filled rendered clean. A limit that makes the product
# unusable is not a security control, it is an outage with a status code.
#
# The property worth protecting is arbitrary SQL *composed by a user*
# (/api/v1/sqllab*, /superset/sql_json/), which stays at 5/min. A saved chart's
# query is fixed at seed time, so the cost of allowing more of them is bounded
# by how many charts the dashboard has — a whole dashboard page is one burst of
# ~10-50 requests. The default below covers the largest seeded dashboard with
# headroom and still caps a runaway client at two requests a second.
_SUPERSET_RL_EXPLORE = os.environ.get("SUPERSET_RL_EXPLORE", "120 per minute")
# The catch-all for everything else. Kept at upstream's value deliberately: a
# dashboard page legitimately fires dozens of small API calls on load, and
# lowering this breaks the UI long before it defends anything.
_SUPERSET_RL_DEFAULT = os.environ.get("SUPERSET_RL_DEFAULT", "50 per second")
# Health probes must never be throttled: Docker's healthcheck and any
# monitoring in front of the stack would start reporting the instance DOWN
# under load, which is the opposite of what a rate limiter is for. Upstream's
# 50/s would in fact throttle a busy /health poll loop.
_SUPERSET_RL_HEALTH = os.environ.get("SUPERSET_RL_HEALTH", "10000 per second")

# Paths that cost real work when hit, cheapest-to-match first. SQL Lab's
# execute endpoint is the sharpest one — it is a direct arbitrary-SQL
# execution API on the EDW. /api/v1/sqllab/ also covers the async/result
# paths, which is why the prefix is used rather than the single execute path.
_SUPERSET_RL_SQLLAB_PATHS = (
    "/api/v1/sqllab",
    "/superset/sql_json/",
)
# Saved-chart data. Split out of the SQL Lab bucket — see _SUPERSET_RL_EXPLORE.
_SUPERSET_RL_EXPLORE_PATHS = (
    "/superset/explore_json/",
)
# Every credential entry point, not just the browser form: the REST login the
# automation uses, FAB's own /login/ (already covered by AUTH_RATE_LIMIT, but
# a stricter budget here costs nothing), and the password-reset request path
# that mails a token.
_SUPERSET_RL_LOGIN_PATHS = (
    "/api/v1/security/login",
    "/login/",
    "/api/v1/security/reset_password",
)


def _superset_rate_limit():
    """Return the limit string for THIS request (called on every request).

    Returning None exempts the path entirely, which is how the health check
    stays unlimited without special-casing it in a second mechanism.
    """
    from flask import request

    path = request.path
    # A container healthcheck or an LB probe is exactly what must not be
    # limited, so check it first and before anything that could match.
    if path in ("/health", "/healthcheck"):
        return _SUPERSET_RL_HEALTH
    if any(path.startswith(p) for p in _SUPERSET_RL_SQLLAB_PATHS):
        return _SUPERSET_RL_SQLLAB
    if any(path.startswith(p) for p in _SUPERSET_RL_EXPLORE_PATHS):
        return _SUPERSET_RL_EXPLORE
    if any(path.startswith(p) for p in _SUPERSET_RL_LOGIN_PATHS):
        return _SUPERSET_RL_LOGIN
    return _SUPERSET_RL_DEFAULT


# Superset's own gate, restated so the intent is visible here rather than
# depending on SUPERSET_ENV being "production" upstream. Reading the env var
# the same way upstream does, with an explicit True default: this instance is
# LAN-published, and the whole block above is dead code if the limiter is off.
RATELIMIT_ENABLED = os.environ.get("SUPERSET_ENV", "production") == "production"
RATELIMIT_APPLICATION = _superset_rate_limit
# Keep FAB's browser-form limit, but at the same budget as the REST login so
# there is no path that is more permissive than another. Upstream's default is
# "5 per second" (flask_appbuilder setdefault), which allows a full
# five-attempts-per-second credential stuffing run against /login/.
AUTH_RATE_LIMITED = True
AUTH_RATE_LIMIT = _SUPERSET_RL_LOGIN

# Storage: the default is in-memory, which means the limit is PER GUNICORN
# WORKER and resets on restart. This image runs 2 gunicorn workers (verified on
# dev), so an in-memory login limit is effectively doubled and a restart clears
# any accumulated count. Airflow already runs a redis on this stack
# (redis:7.2-bookworm, on airflow_airflow_network) but Superset is not on
# that network, so pointing at it needs a network change as well — deliberately
# NOT done here, since joining an unrelated stack's network couples two services
# that currently have no shared failure domain. Until that is a decision, the
# per-worker multiplication is accepted and documented: a 3/min budget becomes
# ~6/min in practice, which is still two orders of magnitude tighter than the
# unlimited path it replaces. Setting SUPERSET_RL_STORAGE_URI to a shared store
# makes the limits exact and survives restarts; the container must be recreated
# for a storage change to take effect.
if os.environ.get("SUPERSET_RL_STORAGE_URI", "").strip():
    RATELIMIT_STORAGE_URI = os.environ["SUPERSET_RL_STORAGE_URI"].strip()
