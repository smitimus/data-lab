#!/usr/bin/env python3
"""
edw.py — the ONE place a python consumer resolves the EDW credential
=====================================================================
WHY THIS MODULE EXISTS (t_e80cce98)
-----------------------------------
The superuser credential for the EDW (`POSTGRES_USER` / `POSTGRES_PASSWORD` in
`global.env`) is rotated by `generate-secrets.sh`, injected into every airflow
container by `airflow/compose.yaml`, and declared for dbt in
`airflow/dbt/profiles.yml` as `password: "{{ env_var('POSTGRES_PASSWORD', '') }}"`.

Before this module, every python consumer resolved that credential its own way:

* `tools/record_source_freshness.py` yaml-loaded the profile and rendered the
  Jinja by hand (`load_profile_dsn`);
* `semantic_serve.py` had a second copy of the loader and a second renderer;
* `grocery_ingest_api.py` built its own `EDW_CONN` dict from `os.getenv`;
* `airflow/dbt/grocery/tools/check_customer_tests_are_live.py` built a fourth;
* `verisim_readiness.py` imported the ingest's dict;
* `export_exec_report.py` and `record_volume_history.py` imported the freshness
  loader;
* `superset/setup.py` and `superset/superset_config.py` interpolated
  `os.environ.get('POSTGRES_PASSWORD', 'postgres')` into a URI — a published
  fallback instead of a copy of the loader, the same class of defect.

All the airflow consumers above now go through this module. The two superset files
are the one documented exception: they run in the Superset container, which has no
dbt profile mounted, so they read the variable with NO fallback (a `postgres`
default shipped the published literal whenever the variable was missing) — which
is why the guard distinguishes a published default from a literal.

That is why t_521f96b2's rotation touched one place and missed the others: there
was no one place to touch. This module is that place. Every airflow consumer above
now imports `connect()` / `connection_kwargs()` / `profile_params()` / `dsn()` from
here, and a rotation is:

    ALTER USER postgres WITH PASSWORD '<new>'   -- the database decides
    global.env (bare token)                     -- the declaration
    python3 global-env-sync.py                  -- every service .env
    recreate the airflow / superset containers  -- they hold the value in env

No python file in this repo carries the value, so **no python edit is part of a
rotation**. If a consumer needs a credential, it calls this module.

The rule is enforced offline, on the tree, before a slot sees it:

    bash e2e-testing/test-edw-python-credential.sh

(engine: `e2e-testing/lib/audit_python_credentials.py`) — it fails a hard-coded
password, a published-literal fallback, an EDW URL carrying a literal password, a
`PGPASSWORD=` value in a string, an unrendered `env_var()` template reaching
`psycopg2.connect`, and, under `airflow/`, any `POSTGRES_PASSWORD` read outside
this file. That is the guard whose absence let the rotation of t_521f96b2 miss
four consumers.

IMPORTING IT (from `airflow/dags` and from `airflow/dbt/grocery`)
---------------------------------------------------------------
This file is the module; `edw` is the name every consumer imports, and it is found
by putting the directory that holds this file on `sys.path`:

* a tool run as `python .../dags/tools/<tool>.py` gets it for free — python puts
  the script's own directory first;
* a DAG file under `airflow/dags` inserts the tools directory (the DagBag puts
  `dags` on `sys.path`, not `dags/tools`), as `grocery_ingest_api.py` and
  `semantic_serve.py` do:
      sys.path.insert(0, "/opt/airflow/dags/tools"); import edw
* `airflow/dags/edw.py` is a **loader shim**, not a copy: with only
  `airflow/dags` on `sys.path` (the DagBag, and `cd airflow/dags && python -c
  "import edw"`) `import edw` lands on the shim, which executes THIS file as the
  module named `edw` and replaces itself in `sys.modules`. One module object per
  process (`edw.__file__` is this file), one owner, one resolution path; if this
  file was already imported as `edw` the shim reuses it instead of re-executing;
* `airflow/dbt/grocery` is a dbt project, not a python package, and has neither
  directory on its path. A script run there inserts the tools dir explicitly:
      sys.path.insert(0, "<repo>/airflow/dags/tools")   # or /opt/airflow/dags/tools
      import edw
  The one control under that tree (`tools/check_customer_tests_are_live.py`)
  already does the equivalent: `load_edw()` locates this file by repo layout or
  at `/opt/airflow/dags/tools` (the `/tmp` copy the container runs) and refuses
  when it cannot, rather than carrying a credential of its own.

WHERE THE VALUE COMES FROM
--------------------------
`airflow/dbt/profiles.yml`, which is mounted into the airflow containers and is
the committed single source of truth for host/port/user/password/dbname and the
sslmode/sslrootcert pair t_2cecee9b made load-bearing. The password there is a
Jinja `env_var(…)` expression, because dbt renders profiles and this repo is
published — so the text on disk is a template, not a password.

`yaml.safe_load` does NOT render that template. Handing the template text to
libpq authenticates with the expression itself, which is exactly what happened
on test/107 during a full cycle (t_f4bd4e9b): the retention at-rest sensor died
with `password authentication failed for user "postgres"` after sending
`{{ env_var('POSTGRES_PASSWORD', '') }}` as the password. So every value read
from the profile goes through `resolve_profile_value()` here, and a template
this module cannot render is a hard error — never a guess.

EMPTY IS A REFUSAL, NOT A CREDENTIAL
------------------------------------
If `POSTGRES_PASSWORD` is unset the profile's default (`''`) renders to an empty
string. `connect()` / `dsn()` / `connection_kwargs()` raise `EdwCredentialError`
before opening a socket, with a message that names this module and the variable
(`POSTGRES_PASSWORD`), and the files that supply it. An auth failure 40 tasks into
the ingest (measured, t_f4bd4e9b) is a much worse diagnostic than a refusal at the
call, and a fallback to the published literal would have been a silent one.
"""
from __future__ import annotations

import os
import re
from urllib.parse import quote

# Where dbt's profile lives inside the airflow containers. Standalone callers may
# override it (tests point it at a temp dir).
PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
PROFILE_NAME = "grocery"

# What the value looks like when it is missing, for the refusal message. Kept in
# one place so a consumer that catches EdwCredentialError can quote the same var.
CREDENTIAL_ENV = "POSTGRES_PASSWORD"


class EdwCredentialError(RuntimeError):
    """The EDW credential could not be resolved. Raised before connecting."""


# The ONLY Jinja form a postgres profile's `password` may use. profiles.yml is read
# by dbt (which renders it) AND by the loaders here (which do not), so a template
# handed straight to libpq authenticates with the literal template text.
# Measured on test/107 (t_f4bd4e9b): after profiles.yml moved to
# `password: "{{ env_var('POSTGRES_PASSWORD', '') }}"` (t_521f96b2), the retention
# at-rest sensor died with
#   `password authentication failed for user "postgres"`
# and took the whole cycle's phase 6 with it — the string it sent as the password
# was the Jinja expression itself. Anything more elaborate than this pattern is a
# hard error rather than a guess: a loader that silently sends a template is worse
# than one that refuses.
_ENV_VAR_TEMPLATE = re.compile(
    r"^\s*\{\{\s*env_var\(\s*['\"](?P<name>[A-Za-z_][A-Za-z0-9_]*)['\"]"
    r"\s*(?:,\s*['\"](?P<default>[^'\"]*)['\"]\s*)?\)\s*\}\}\s*$"
)

# The profile keys that are libpq connection settings. dbt's own keys (threads,
# schema, type) are dbt's business. `connect_timeout` is accepted by both.
LIBPQ_KEYS = ("host", "port", "user", "password", "dbname", "sslmode",
              "sslrootcert", "connect_timeout")


def resolve_profile_value(value, where="profiles.yml"):
    """Render the one Jinja form dbt allows in a profile: `{{ env_var('X', 'd') }}`.

    A plain value is returned unchanged. A template that is not exactly this form
    raises, because guessing would authenticate with garbage.
    """
    if not isinstance(value, str) or "{{" not in value:
        return value
    match = _ENV_VAR_TEMPLATE.match(value)
    if not match:
        raise ValueError(
            f"{where} uses a Jinja expression this loader cannot render: {value!r}"
            f" (only {{{{ env_var('NAME'[, 'default']) }}}} is supported)")
    name, default = match.group("name"), match.group("default")
    if name in os.environ:
        return os.environ[name]
    if default is None:
        raise EdwCredentialError(
            f"edw.py refuses the EDW connection: {where} reads env_var({name!r}) "
            f"with no default and {name} is not set in this process — refusing to "
            "connect with an empty credential")
    return default


def profile_params(profiles_dir=None, profile_name=PROFILE_NAME, target=None):
    """libpq kwargs from dbt's OWN profiles.yml, password rendered.

    Why not a bare `psycopg2.connect()`: the airflow-worker container sets no PG*
    environment variables at all (verified: the only DB-ish var present is
    `DBT_PROFILES_DIR`), so libpq's defaults would look for a local socket as
    root and fail. And why not hardcode host/password here: profiles.yml is the
    committed single source of truth for the EDW connection — host, port, user,
    password, dbname, and the sslmode/sslrootcert pair — so copying those values
    into a second file would be a second place for a credential to live and a
    second place for the TLS policy to drift from the one dbt enforces.

    Returns `LIBPQ_KEYS`-shaped keys; values the profile omits are `None` and are
    dropped by `connect()` so libpq falls back to its own defaults rather than
    receiving an explicit null. Passwords and other values are NOT assembled into
    a URI (a URI would drop or mangle ssl-mode keys, and a password with
    URL-unsafe characters would need escaping for no gain) — `dsn()` exists for
    the consumers that genuinely need a URL.
    """
    import yaml

    path = os.path.join(profiles_dir or PROFILES_DIR, "profiles.yml")
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"dbt profiles.yml not found at {path} — cannot resolve the EDW "
            "connection without duplicating credentials")
    with open(path) as fh:
        profiles = yaml.safe_load(fh) or {}

    profile = profiles.get(profile_name)
    if not profile:
        raise KeyError(
            f"profile {profile_name!r} is not defined in {path} "
            f"(found: {sorted(profiles)})")
    target = target or profile.get("target")
    outputs = profile.get("outputs") or {}
    if target not in outputs:
        raise KeyError(
            f"target {target!r} is not defined for profile {profile_name!r} in "
            f"{path} (found: {sorted(outputs)})")
    out = outputs[target]

    if out.get("type") != "postgres":
        raise ValueError(
            f"profile {profile_name!r} target {target!r} is type "
            f"{out.get('type')!r}, not 'postgres' — python consumers here speak "
            "libpq via psycopg2 and cannot use anything else")

    where = f"{path} {profile_name}/{target}"
    return {
        "host": out.get("host"),
        "port": out.get("port"),
        "user": out.get("user"),
        "password": resolve_profile_value(out.get("password"), where),
        "dbname": out.get("dbname"),
        "sslmode": out.get("sslmode"),
        "sslrootcert": out.get("sslrootcert"),
        "connect_timeout": out.get("connect_timeout"),
    }


def connection_kwargs(profiles_dir=None, profile_name=PROFILE_NAME, target=None):
    """psycopg2 kwargs for the EDW — the dict `connect()` and `dsn()` build from.

    Same keys `profile_params()` returns (`dbname` is psycopg2's `db`; the
    `sslmode`/`sslrootcert` pair rides along so the TLS policy stays the one dbt
    enforces), and the password is already rendered. This is the contract entry
    point (t_28ea6943); unlike the raw loader it refuses an empty credential *here*,
    with `EdwCredentialError` naming this module and `POSTGRES_PASSWORD`, rather
    than letting libpq answer `password authentication failed for user "postgres"`
    40 tasks into a run (t_f4bd4e9b). It never falls back to the published literal.
    """
    params = profile_params(profiles_dir, profile_name, target)
    path = os.path.join(profiles_dir or PROFILES_DIR, "profiles.yml")
    require_credential(params, f"{path} {profile_name}/{target or 'default'}")
    return params


def require_credential(params, where):
    """An empty password is a configuration gap with a paper trail, not a login."""
    if params.get("password"):
        return
    raise EdwCredentialError(
        f"edw.py refuses the EDW connection: {CREDENTIAL_ENV} is not set, so the "
        f"params resolved from {where} have no credential. It is generated by "
        "generate-secrets.sh and propagated by global-env-sync.py; the airflow "
        "containers read it from airflow/.env (t_521f96b2, and see t_f4bd4e9b "
        "for why a literal here was worse than a refusal).")


def _libpq():
    """The postgres driver, imported at connect time only.

    Deliberately lazy: this module is imported by DAG files, tools and the offline
    guards, and only `connect()` needs a driver. Importing it here keeps every
    resolver (`profile_params`, `connection_kwargs`, `dsn`,
    `resolve_profile_value`) usable from a plain python with no `psycopg2`
    installed — which is where the guards run.
    """
    try:
        import psycopg2
    except ImportError as exc:  # noqa: BLE001 - loud, and it names the fix
        raise EdwCredentialError(
            f"the EDW connection needs psycopg2 ({exc}); run this inside an "
            "airflow container or install psycopg2-binary") from exc
    return psycopg2


def connect(dsn=None, profiles_dir=None, profile_name=PROFILE_NAME, target=None,
            **overrides):
    """Open the EDW connection — the only way python code here should do it.

    `dsn` wins when given (a caller with a pinned connection string). Otherwise
    the returned kwargs of `profile_params()` are used with `overrides` applied
    (e.g. `dbname="airflow"` for the metadata database). Values that are `None`
    are dropped, and an unresolved credential raises `EdwCredentialError` before
    a socket is opened.
    """
    if dsn:
        return _libpq().connect(dsn)
    path = os.path.join(profiles_dir or PROFILES_DIR, "profiles.yml")
    params = connection_kwargs(profiles_dir, profile_name, target)
    params.update({k: v for k, v in overrides.items() if v is not None})
    params = {k: v for k, v in params.items() if v is not None}
    require_credential(params, f"{path} {profile_name}/{target or 'default'}")
    return _libpq().connect(**params)


def dsn(profiles_dir=None, profile_name=PROFILE_NAME, target=None, **overrides):
    """A libpq URL for the EDW, built from the same profile — for URL consumers.

    Superset stores a SQLAlchemy URI, the Prometheus exporter takes a DSN, and a
    shell may need one. Those are outside this repo's python, but a python
    consumer that needs a URL must call this rather than assembling one by hand:
    the password is URL-quoted here, and the value still comes from one place.
    `e2e-testing/test-edw-python-credential.sh` fails a hand-built URL that
    carries a literal password.
    """
    params = connection_kwargs(profiles_dir, profile_name, target)
    params.update({k: v for k, v in overrides.items() if v is not None})
    where = os.path.join(profiles_dir or PROFILES_DIR, "profiles.yml")
    require_credential(params, where)
    missing = [k for k in ("host", "user", "dbname") if not params.get(k)]
    if missing:
        raise ValueError(
            f"{where} does not define {', '.join(missing)} for "
            f"{profile_name}/{target or 'default'} — cannot build an EDW DSN")
    query = []
    for key in ("sslmode", "sslrootcert", "connect_timeout"):
        if params.get(key):
            query.append(f"{key}={quote(str(params[key]), safe='')}")
    url = (f"postgresql://{quote(str(params['user']), safe='')}:"
           f"{quote(str(params['password']), safe='')}"
           f"@{params['host']}:{params.get('port') or 5432}/{params['dbname']}")
    return url + ("?" + "&".join(query) if query else "")
