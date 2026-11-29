#!/usr/bin/env python3
"""
edw — `import edw` from `airflow/dags` IS the owner, `tools/edw.py`
==================================================================
The EDW credential has exactly one resolution path — `airflow/dags/tools/edw.py`
(t_e80cce98, t_28ea6943) — and this file is not a second one. It *executes that
file as the module named `edw`* and replaces itself with it in `sys.modules`, so a
process ends up with ONE module object:

    import edw
    edw.__file__          ->  .../airflow/dags/tools/edw.py
    from edw import connect   # the owner's own function object

Nothing here defines, loads, renders or defaults a credential: there is no dict,
no `os.environ` read and no fallback. A second resolution path is the defect this
module exists to prevent, and `e2e-testing/test-edw-python-credential.sh` fails a
consumer that carries one.

WHY THE SHIM EXISTS
-------------------
The DagBag puts `airflow/dags` on `sys.path`, not `airflow/dags/tools`, so a DAG
file that wants the owner inserts the tools directory itself (as
`grocery_ingest_api.py` and `semantic_serve.py` do). With this shim, a plain
`import edw` also works with only `airflow/dags` importable — the DagBag,
`cd airflow/dags && python -c "import edw; print(edw.dsn())"`, and any tool that
already runs from this directory. Because it binds the owner rather than copying
it, both routes are the same objects and the same import of `tools/edw.py` is
never executed twice: if the owner is already loaded as `edw`, it is reused.

`airflow/dbt/grocery` (the dbt control scripts) is a dbt project, not a python
package, so it has no such shim: those scripts put `airflow/dags/tools` on
`sys.path` explicitly, or use `tools/check_customer_tests_are_live.py`'s
`load_edw()`, which finds the owner by layout and refuses when it cannot.
"""
import importlib.util
import pathlib
import sys

_OWNER_FILE = pathlib.Path(__file__).resolve().parent / "tools" / "edw.py"

_loaded = sys.modules.get("edw")
if _loaded is not None and pathlib.Path(
        getattr(_loaded, "__file__", "") or "").resolve() == _OWNER_FILE:
    # The owner is already this module (a second import path reached us, or this
    # file was exec'd by path while `edw` was loaded). Reuse it — do not execute
    # the owner again and do not create a second module object.
    _owner = _loaded
else:
    _spec = importlib.util.spec_from_file_location("edw", _OWNER_FILE)
    if _spec is None or _spec.loader is None:  # pragma: no cover - impossible
        raise ImportError(f"edw.py cannot load the EDW credential owner at {_OWNER_FILE}")
    _owner = importlib.util.module_from_spec(_spec)
    sys.modules["edw"] = _owner          # replace this shim in sys.modules
    _spec.loader.exec_module(_owner)

# Belt and braces for a caller that loaded THIS file under another module name
# (e.g. `spec_from_file_location("edw_dags_shim", ...)`): give it the same public
# surface instead of an empty module. Spelled out so `from edw import *` cannot
# leak the owner's stdlib imports (os, re, quote) into a consumer's namespace.
__all__ = [
    "CREDENTIAL_ENV",
    "LIBPQ_KEYS",
    "PROFILE_NAME",
    "PROFILES_DIR",
    "EdwCredentialError",
    "connect",
    "connection_kwargs",
    "dsn",
    "profile_params",
    "require_credential",
    "resolve_profile_value",
]
globals().update({name: getattr(_owner, name) for name in __all__})
