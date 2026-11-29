#!/usr/bin/env python3
"""
Profile password rendering (t_f4bd4e9b)
========================================
    docker exec airflow-worker python /opt/airflow/dags/tests/test_profile_env_var.py

Plain asserts, exit 0 = pass. Needs no database, but it DOES need psycopg2: the
`connect()` refusal case only means something where the driver is importable (see
t_c35090b5 below), so the suite asserts the driver is present and names the
container command when it is not. Run it inside the airflow image.

WHY THIS EXISTS
---------------
`dbt/profiles.yml` is read by TWO kinds of consumer:

* dbt itself, which RENDERS the profile (so `password: "{{ env_var(...) }}"` is
  the real password);
* the python loaders — `tools/record_source_freshness.load_profile_dsn` (used by
  the freshness recorder and by `apply_retention`'s metadata connection) and
  `semantic_serve.profile_connection_kwargs` — which `yaml.safe_load` the same
  file and get the TEMPLATE TEXT.

Before t_521f96b2 the profile carried the literal `password: postgres`, so both
readers agreed by accident. The move to `env_var` made the second reader send
`{{ env_var('POSTGRES_PASSWORD', '') }}` as the password. Measured on test/107
during a full cycle (t_f4bd4e9b): `grocery_retention`'s `wait_for_loads_at_rest`
sensor died with `password authentication failed for user "postgres"`, the run
went `failed`, and phase 6 failed the cycle — reported only as "retention
catch-up run ended failed".

So: one renderer (`resolve_profile_value`), used by every consumer, refusing
anything it cannot render rather than sending a template to libpq.

t_e80cce98 made that literal: the renderer, the profile loader and the connector
all live in `airflow/dags/tools/edw.py`, which is now the ONE owner of the EDW
credential. `record_source_freshness` re-exports them for its callers, and this
file pins the identity (`load_profile_dsn IS edw.profile_params`) plus the owner's
own contract: `dsn()` URL-quotes, and both `dsn()` and `connect()` refuse an empty
credential before a socket. The static rule that keeps a new consumer from
resolving the credential its own way is
`e2e-testing/test-edw-python-credential.sh`.

t_c35090b5 — the accidental green this file had: `connect()`'s signature is
`connect(dsn=None, profiles_dir=None, …)`, and the guard called
`connect(<profiles dir>)` positionally, so the directory became the DSN. In the
container (psycopg2 present) libpq raised `invalid dsn: missing "="` and reddened
full-cycle phase 8a-vii; on a host with no psycopg2 the same line raised
`EdwCredentialError` ("needs psycopg2") and the type-only assertion went green.
The call now passes `profiles_dir=`, and the assertion also requires the message
to name `edw.CREDENTIAL_ENV` — a type-only match can no longer stand in for the
right reason.
"""
from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

DAGS_DIR = Path(__file__).resolve().parents[1]
TOOLS_DIR = DAGS_DIR / "tools"
for path in (str(TOOLS_DIR), str(DAGS_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

import record_source_freshness as rsf  # noqa: E402  (path set above)

PROFILE_TEMPLATE = """grocery:
  target: dev
  outputs:
    dev:
      type: postgres
      host: postgres
      port: 5432
      user: postgres
      password: "{password}"
      dbname: grocery
      schema: staging
      sslmode: verify-full
      sslrootcert: /etc/pg/tls/ca.crt
"""

CASES = 0


def ok(name: str, cond: bool, detail: str = "") -> None:
    global CASES
    CASES += 1
    if not cond:
        raise AssertionError(f"{name} {detail}".strip())
    print(f"  PASS {name}")


@contextmanager
def env(**values):
    """Set/unset environment variables for the duration of a block."""
    saved = {k: os.environ.get(k) for k in values}
    try:
        for k, v in values.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def write_profile(directory: str, password: str) -> str:
    Path(directory, "profiles.yml").write_text(
        PROFILE_TEMPLATE.format(password=password))
    return directory


def expect_raises(name: str, exc_type, fn, *, mentions: str | None = None) -> None:
    try:
        fn()
    except exc_type as exc:
        message = str(exc)
        if mentions is not None and mentions not in message:
            # Same exception type, wrong reason: `connect()` with no driver raises
            # EdwCredentialError too ("needs psycopg2"), so a type-only assertion
            # goes green on a box that never reached the credential check. Refuse
            # that green by name (t_c35090b5).
            raise AssertionError(
                f"{name}: raised {type(exc).__name__}, but not for the expected "
                f"reason — {mentions!r} is absent from the message: "
                f"{message[:160]}") from None
        ok(name, True, f"({type(exc).__name__}: {message[:60]}…)")
        return
    raise AssertionError(f"{name}: expected {exc_type.__name__}, none raised")


def main() -> int:
    print("== resolve_profile_value ==")
    ok("a literal passes through unchanged",
       rsf.resolve_profile_value("postgres") == "postgres")
    ok("None stays None (libpq gets its default)",
       rsf.resolve_profile_value(None) is None)

    with env(PW_TEST=None):
        ok("a missing var falls back to the profile default",
           rsf.resolve_profile_value("{{ env_var('PW_TEST', 'fallback') }}")
           == "fallback")
        expect_raises(
            "a missing var with NO default refuses instead of sending ''",
            RuntimeError,
            lambda: rsf.resolve_profile_value("{{ env_var('PW_TEST') }}"))

    with env(PW_TEST="s3cret-xyz"):
        ok("an exported var wins over the default",
           rsf.resolve_profile_value("{{ env_var('PW_TEST', 'fallback') }}")
           == "s3cret-xyz")
        ok("the profile's real spacing/quoting is tolerated",
           rsf.resolve_profile_value(
               "{{env_var( 'PW_TEST' ,'fallback' )}}") == "s3cret-xyz")

    expect_raises(
        "an unrenderable expression is a hard error, not a guess",
        ValueError,
        lambda: rsf.resolve_profile_value("{{ env_var('A') + '-suffix' }}"))

    print("== load_profile_dsn (the freshness recorder / apply_retention path) ==")
    with tempfile.TemporaryDirectory() as tmp, env(PW_TEST="s3cret-xyz"):
        rsf_dir = write_profile(tmp, "{{ env_var('PW_TEST', '') }}")
        params = rsf.load_profile_dsn(rsf_dir)
        ok("the DSN carries the RENDERED password, not the template",
           params["password"] == "s3cret-xyz",
           f"got {params['password']!r}")
        ok("the rest of the profile still comes through",
           params["host"] == "postgres" and params["dbname"] == "grocery"
           and params["sslmode"] == "verify-full")

    with tempfile.TemporaryDirectory() as tmp, env(PW_TEST=None):
        rsf_dir = write_profile(tmp, "{{ env_var('PW_TEST', '') }}")
        params = rsf.load_profile_dsn(rsf_dir)
        ok("an unset var with an empty default renders to the empty default",
           params["password"] == "",
           "this is dbt's own semantics for env_var('X', '')")

    with tempfile.TemporaryDirectory() as tmp:
        rsf_dir = write_profile(tmp, "postgres")
        ok("a literal profile keeps working (no env needed)",
           rsf.load_profile_dsn(rsf_dir)["password"] == "postgres")

    print("== semantic_serve.profile_connection_kwargs (the serve path) ==")
    spec = importlib.util.spec_from_file_location(
        "semantic_serve_under_test", DAGS_DIR / "semantic_serve.py")
    assert spec is not None and spec.loader is not None, "cannot load semantic_serve.py"
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module          # dataclasses resolves cls.__module__ here
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory() as tmp, env(PW_TEST="s3cret-xyz"):
        serve_dir = write_profile(tmp, "{{ env_var('PW_TEST', '') }}")
        kwargs = module.profile_connection_kwargs(serve_dir, target="dev")
        ok("the serve connection carries the RENDERED password",
           kwargs.get("password") == "s3cret-xyz", f"got {kwargs.get('password')!r}")

    print("== tools/edw.py — the ONE owner (t_e80cce98) ==")
    sys.path.insert(0, str(TOOLS_DIR))
    import edw  # noqa: E402  (path set above)

    # The defect this card fixes was four consumers resolving the credential four
    # ways. These two identities are the regression: no consumer may carry a
    # second copy of the loader or the connector.
    ok("the freshness loader IS edw.profile_params (not a second copy)",
       rsf.load_profile_dsn is edw.profile_params)
    ok("record_source_freshness re-exports the owner's connect",
       rsf.connect is edw.connect)
    with tempfile.TemporaryDirectory() as tmp, env(PW_TEST="p@ss/word"):
        edw_dir = write_profile(tmp, "{{ env_var('PW_TEST', '') }}")
        url = edw.dsn(edw_dir, target="dev")
        ok("edw.dsn() URL-quotes the password (an unquoted @ would move the host)",
           "p%40ss%2Fword" in url, url)
        ok("edw.dsn() keeps the profile's TLS policy",
           "sslmode=verify-full" in url and "sslrootcert=" in url, url)
        ok("edw.dsn() takes host/port/dbname from the profile",
           "@postgres:5432/grocery" in url, url)
        kwargs = edw.connection_kwargs(edw_dir, target="dev")
        ok("edw.connection_kwargs() renders the password and keeps psycopg2's dbname",
           kwargs.get("password") == "p@ss/word"
           and kwargs.get("dbname") == "grocery"
           and kwargs.get("host") == "postgres"
           and kwargs.get("port") == 5432, str(kwargs))
        # t_28ea6943: connect()/dsn() must be built FROM the contract dict, not
        # from a second resolution. Swap the resolver for a sentinel and watch the
        # DSN follow it. (The sentinel is the rendered profile dict with its
        # host/port/dbname changed — no credential is written down here, which the
        # static guard would rightly flag.)
        sentinel = dict(kwargs, host="sentinel-host", port=1, dbname="d")
        real = edw.connection_kwargs
        edw.connection_kwargs = lambda *a, **k: dict(sentinel)
        try:
            sentinel_url = edw.dsn(edw_dir)
            ok("edw.dsn() is built from connection_kwargs() (one resolution path)",
               "@sentinel-host:1/d" in sentinel_url, sentinel_url)
        finally:
            edw.connection_kwargs = real

    print("== airflow/dags/edw.py — the loader shim (t_28ea6943) ==")
    ok("import edw from airflow/dags IS tools/edw.py (one module object)",
       Path(edw.__file__).resolve() == (TOOLS_DIR / "edw.py").resolve(),
       f"edw.__file__={edw.__file__}")
    shim_spec = importlib.util.spec_from_file_location("edw_dags_shim",
                                                       DAGS_DIR / "edw.py")
    assert shim_spec is not None and shim_spec.loader is not None, \
        "cannot load airflow/dags/edw.py"
    shim = importlib.util.module_from_spec(shim_spec)
    sys.modules[shim_spec.name] = shim
    shim_spec.loader.exec_module(shim)
    ok("the dags/ shim binds the owner's own objects (one owner, not a copy)",
       shim.connect is edw.connect
       and shim.connection_kwargs is edw.connection_kwargs
       and shim.profile_params is edw.profile_params
       and shim.dsn is edw.dsn
       and shim.EdwCredentialError is edw.EdwCredentialError)
    with tempfile.TemporaryDirectory() as tmp, env(PW_TEST=None):
        edw_dir = write_profile(tmp, "{{ env_var('PW_TEST', '') }}")
        # The refusal below happens BEFORE a socket AND before the driver import,
        # so it must be observable on a box with no psycopg2. But that is exactly
        # what hid t_c35090b5: with no driver, `connect()` raised EdwCredentialError
        # from `_libpq()` ("needs psycopg2") whatever it was passed, so a positional
        # `connect(<profiles dir>)` — read as a `dsn`, red inside the container with
        # `invalid dsn: missing "="` — looked green here. Two teeth, both cheap:
        # say out loud that the driver must be present, and require the refusal to
        # name the credential variable (the driver error does not).
        ok("psycopg2 is importable, so the connect() refusal below is a real one",
           importlib.util.find_spec("psycopg2") is not None,
           "no driver in this interpreter: run this suite inside the airflow image — "
           "docker exec -e PYTHONPATH=/opt/airflow/dags airflow-worker python "
           "/opt/airflow/dags/tests/test_profile_env_var.py")
        expect_raises("edw.dsn() refuses an empty credential, naming the variable",
                      edw.EdwCredentialError, lambda: edw.dsn(edw_dir),
                      mentions=edw.CREDENTIAL_ENV)
        expect_raises("edw.connect() refuses before opening a socket",
                      edw.EdwCredentialError,
                      lambda: edw.connect(profiles_dir=edw_dir),
                      mentions=edw.CREDENTIAL_ENV)
        expect_raises("edw.connection_kwargs() refuses at resolution, naming the variable",
                      edw.EdwCredentialError,
                      lambda: edw.connection_kwargs(edw_dir),
                      mentions=edw.CREDENTIAL_ENV)
        # The refusal has to be attributable: a bare "no credential" from
        # somewhere in a stack of loaders is what made the original defect slow to
        # find. Name the owner module as well as the variable.
        try:
            edw.connection_kwargs(edw_dir)
        except edw.EdwCredentialError as exc:
            text = str(exc)
            ok("the refusal names the owner module as well as the variable",
               "edw.py" in text and edw.CREDENTIAL_ENV in text, text[:160])
        else:  # pragma: no cover - the expect_raises above already failed
            raise AssertionError("edw.connection_kwargs() accepted an empty credential")

    print(f"\nAll {CASES} cases passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
