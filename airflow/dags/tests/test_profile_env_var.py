#!/usr/bin/env python3
"""
Profile password rendering (t_f4bd4e9b)
========================================
    docker exec airflow-worker python /opt/airflow/dags/tests/test_profile_env_var.py

Plain asserts, exit 0 = pass. Needs no database (psycopg2 is imported by the
loader's module, so run it where psycopg2 is installed — the worker).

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


def expect_raises(name: str, exc_type, fn) -> None:
    try:
        fn()
    except exc_type as exc:
        ok(name, True, f"({type(exc).__name__}: {str(exc)[:60]}…)")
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

    print(f"\nall {CASES} cases passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
