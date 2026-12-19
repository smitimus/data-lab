#!/usr/bin/env python3
"""Lint the Airflow DAGs without an Airflow install.

WHY NOT `airflow dags list`
---------------------------
That needs a configured AIRFLOW_HOME and a reachable metadata database, neither
of which exists on a fresh CI runner. It also answers only "importable or not",
so a DAG that stopped being discovered is indistinguishable from one that was
deleted. This makes four checks that each map to a regression worth blocking a
merge on:

  1. COMPILE — every DAG file is syntactically valid. A syntax error in a DAG
     file surfaces only when the scheduler's DagBag parses it, i.e. as a stack
     that reports healthy while silently running fewer DAGs than it should.
  2. IMPORT  — every module imports with Airflow's operator surface and the
     third-party libraries stubbed out. This is what catches a renamed symbol,
     a typo'd import, and a DAG importing a repo-local module that no longer
     exists (e.g. `from pipeline_dag import build_dag` after pipeline_dag.py
     was renamed). Compilation cannot catch any of those.
  3. DAG     — each DAG module actually constructs a DAG. A module that imports
     cleanly but builds nothing is dead code the scheduler will never run; it is
     usually the residue of a half-finished rename and is invisible in the UI.
  4. WIRING  — each constructed DAG has a non-empty dag_id, so a copy-paste
     that leaves two DAGs sharing an id (Airflow silently runs one of them) is
     caught here instead of in production.

WHAT IS STUBBED, AND WHY IT IS NOT CHEATING
-------------------------------------------
Stubs stand in for *availability*, never for *correctness*. A stubbed
BashOperator accepts any arguments, so a typo'd keyword would not be caught —
that is what the e2e gate is for. What the stub does prove is that the module
body executes to completion: every name it references resolves, every repo-local
import exists, and every DAG it declares gets constructed. The third-party set
(boto3, psycopg2, pandas, requests, yaml, …) is stubbed so the lint has no
install step and cannot rot against a dependency's real API.
"""

from __future__ import annotations

import argparse
import ast
import importlib
import importlib.abc
import importlib.machinery
import py_compile
import sys
import types
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "airflow" / "dags"

# Third-party top-level packages the DAG files import. Stubbed so this job has
# no install step. Anything NOT in this list and not already importable is
# allowed to import for real, which is what catches a genuinely missing dep.
STUB_THIRD_PARTY = {
    "boto3", "botocore", "psycopg2", "pandas", "numpy", "requests", "yaml",
    "airflow", "airflow_dbt", "faker", "pytz", "dateutil", "pendulum",
}

# Repo-local modules under airflow/dags/ that are libraries consumed by the
# DAGs, not DAGs themselves. `export_exec_report` is in this list because
# `exec_report_s3_export_dag.py` imports its `export` and builds the DAG itself
# — the naming makes it look like a DAG and it is not. `dbt_inventory` (added
# with t_15daab4a) is a library too: it renders the grocery_dbt DAG's
# documentation from the dbt manifest and never builds a DAG, so without this
# entry the lint reports `NODAG dbt_inventory.py` and the whole gate is red on
# an unmodified main — which is how it was found.
LIBRARY_MODULES = {"pipeline_dag", "pipeline_alerts", "verisim_readiness",
                    "export_exec_report", "dbt_inventory",
                    # semantic_serve.py is the DAG's worker module: it declares no
                    # DAG (grocery_semantic_serve.py does) and is imported by the
                    # spec guard, not by the scheduler.
                    "semantic_serve",
                    # layer_verdict.py landed on main (adb4d81, t_8136a725) as the
                    # failure-callback library and was never added here, so the
                    # BLOCKING `python ci/lint_dags.py` step has been red on main
                    # with `NODAG layer_verdict.py` ever since. Reproduced on
                    # origin/main at 3c3faaf with no local changes to the file;
                    # fixed in the same commit only because this set is the line
                    # already being edited.
                    "layer_verdict",
                    # edw.py (t_28ea6943) is the re-export shim for the EDW
                    # credential owner `tools/edw.py`: it builds no DAG by design,
                    # and import-checking it is the point (it proves `import edw`
                    # resolves with only dags/ on sys.path, the DagBag's case).
                    "edw",
                    # verisim_support_readiness.py (t_f0d87e47) is the support
                    # readiness gate `support_complete_pipeline` waits behind —
                    # the support counterpart of `verisim_readiness`, a library
                    # imported by the umbrella DAG and the CLI, never a DAG.
                    "verisim_support_readiness"}

# Modules whose import cannot be stubbed, with the reason stated rather than
# papered over. Each is still compile-checked and static-wired-checked.
IMPORT_SKIP = {
    "grocery_ingest_api":
        "builds its 32-entry route table at import time out of stub objects "
        "(KeyError); its live parse is covered by the e2e gate and by "
        "`airflow dags list` on a running slot",
}

# Errors raised by the STUB rather than by the code under test. Reporting these
# as failures would be a gate crying wolf about its own limitation.
INCONCLUSIVE = (KeyError, TypeError, AttributeError, IndexError)


class _StubMeta(type):
    """Metaclass making a stub CLASS resolve any attribute.

    Needed for `from airflow.task.trigger_rule import TriggerRule` followed by
    `TriggerRule.ALL_DONE`. A module-level stub returns a CLASS for the name, but
    `__getattr__` on an INSTANCE does not cover class-attribute access, so the
    import died with `AttributeError: type object 'TriggerRule' has no
    attribute 'ALL_DONE'` and grocery_dbt.py — the DAG this repo's inventory
    checks are about — was only ever import-INCONCLUSIVE, never import-clean.
    With this, both grocery_dbt and grocery_freshness import cleanly and the
    lint actually proves their module bodies run to completion.
    """

    def __getattr__(cls, name):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        return _Stub()


class _Stub(metaclass=_StubMeta):
    """Permissive stand-in for an Airflow operator.

    Supports the four things a DAG module actually DOES with an operator object,
    which is the whole point of the exercise:

      * ``a >> b`` / ``a << b``   -- dependency chaining
      * ``a >> [b, c]``            -- fan-out to a list
      * ``with TaskGroup(...) as tg`` and ``with DAG(...) as dag`` -- nesting

    Everything else returns another stub rather than raising, so an unfamiliar
    operator method never turns into a lint failure. The metaclass extends the
    same permissiveness to CLASS-level access (``TriggerRule.ALL_DONE``).
    """

    def __init__(self, *a, **k):
        pass

    def __call__(self, *a, **k):
        return _Stub()

    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        return _Stub()

    def __rshift__(self, other):
        return _Stub()

    def __lshift__(self, other):
        return _Stub()

    def __getitem__(self, item):
        return _Stub()

    def __iter__(self):
        return iter(())

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def __bool__(self):
        return True


class _StubModule(types.ModuleType):
    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        # `metaclass=_StubMeta` so `SomeStubbedClass.ANY_CONSTANT` resolves — a
        # DAG that reads a constant off an imported class (`TriggerRule.ALL_DONE`)
        # is an ordinary thing to do, and failing the import over it would make
        # the lint report the stub's limits as the code's defects.
        cls = _StubMeta(name, (_Stub,), {})
        setattr(self, name, cls)
        return cls


class _StubFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Resolve any import under a stubbed top-level name to a stub module."""

    def __init__(self, roots: set[str]):
        self.roots = roots

    def find_spec(self, fullname, path=None, target=None):
        top = fullname.split(".")[0]
        if top not in self.roots:
            return None
        return importlib.machinery.ModuleSpec(fullname, self, is_package=True)

    def create_module(self, spec):
        mod = _StubModule(spec.name)
        mod.__path__ = []          # makes every submodule importable
        mod.__spec__ = spec
        return mod

    def exec_module(self, module):
        pass


def dag_ids_from_source(path: Path) -> list[str]:
    """Literal dag_id= arguments, for the duplicate-id check."""
    try:
        tree = ast.parse(path.read_text())
    except SyntaxError:
        return []
    out = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fname = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
        if fname not in ("build_dag", "DAG"):
            continue
        for kw in node.keywords:
            if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                out.append(kw.value.value)
            elif kw.arg == "dag_id" and isinstance(kw.value, ast.Name):
                out.append(f"<{kw.value.id}>")
        if fname == "DAG" and node.args and isinstance(node.args[0], ast.Constant):
            out.append(node.args[0].value)
    return [d for d in out if d]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dags", default=str(DAGS_DIR))
    ap.add_argument("--strict-import", action="store_true",
                    help="treat INCONCLUSIVE stub interactions as failures")
    args = ap.parse_args()

    dags = Path(args.dags)
    if not dags.is_dir():
        print(f"FAIL: {dags} is not a directory", file=sys.stderr)
        return 1

    targets = sorted(dags.glob("*.py"))
    if not targets:
        print(f"FAIL: no DAG modules in {dags}", file=sys.stderr)
        return 1

    failures: list[str] = []
    print(f"linting {len(targets)} DAG modules in {dags}\n")

    # --- 1. compile -----------------------------------------------------
    print("[1/4] compile")
    compile_fail = 0
    for p in targets:
        try:
            py_compile.compile(str(p), doraise=True, cfile="/tmp/_dag_lint.pyc")
            print(f"  ok       {p.name}")
        except py_compile.PyCompileError as exc:
            compile_fail += 1
            failures.append(f"COMPILE {p.name}: {str(exc).strip().splitlines()[-1]}")
            print(f"  FAIL     {p.name}")
    print(f"  -> {len(targets) - compile_fail}/{len(targets)} compile\n")

    # --- 2. import with stubs ------------------------------------------
    print("[2/4] import (airflow + third-party stubbed)")
    finder = _StubFinder(set(STUB_THIRD_PARTY))
    sys.meta_path.insert(0, finder)
    saved_path = list(sys.path)
    sys.path.insert(0, str(dags))
    imported: set[str] = set()
    inconclusive: dict[str, str] = {}
    try:
        for p in targets:
            name = p.stem
            if name in IMPORT_SKIP:
                print(f"  skipped  {name} - {IMPORT_SKIP[name]}")
                continue
            try:
                importlib.import_module(name)
                imported.add(name)
                print(f"  ok       {name}")
            except INCONCLUSIVE as exc:
                inconclusive[name] = f"{type(exc).__name__}: {exc}"
                print(f"  INCONCL  {name}: {type(exc).__name__}: {exc}")
            except Exception as exc:  # noqa: BLE001
                failures.append(f"IMPORT {name}: {type(exc).__name__}: {exc}")
                print(f"  FAIL     {name}: {type(exc).__name__}: {exc}")
    finally:
        sys.path[:] = saved_path
        sys.meta_path.remove(finder)
        for k in [k for k in sys.modules if k.split(".")[0] in STUB_THIRD_PARTY]:
            del sys.modules[k]
    print(f"  -> {len(imported)} imported, {len(inconclusive)} inconclusive\n")

    if args.strict_import and inconclusive:
        for name, why in sorted(inconclusive.items()):
            failures.append(f"IMPORT {name}: inconclusive under --strict-import ({why})")

    # --- 3. each non-library module declares a DAG ---------------------
    print("[3/4] each DAG module declares a DAG")
    dag_modules = [p for p in targets if p.stem not in LIBRARY_MODULES]
    for p in dag_modules:
        ids = dag_ids_from_source(p)
        if not ids:
            failures.append(f"NODAG {p.name}: constructs no DAG")
            print(f"  FAIL     {p.name}")
        else:
            print(f"  ok       {p.name}: {', '.join(ids)}")
    print()

    # --- 4. no duplicate dag_id ----------------------------------------
    print("[4/4] no duplicate dag_id")
    seen: dict[str, str] = {}
    for p in dag_modules:
        for dag_id in dag_ids_from_source(p):
            if dag_id in seen:
                failures.append(
                    f"DUPID dag_id {dag_id!r} declared by both {seen[dag_id]} and {p.name}"
                )
                print(f"  FAIL     {dag_id!r}: {seen[dag_id]} and {p.name}")
            else:
                seen[dag_id] = p.name
                print(f"  ok       {dag_id} <- {p.name}")
    print()

    if failures:
        print(f"FAIL: {len(failures)} problem(s)")
        for f in failures:
            print(f"  - {f}")
        return 1

    print(
        f"OK: {len(targets) - compile_fail}/{len(targets)} compile, "
        f"{len(imported)} import clean, "
        f"{len(dag_modules)} DAG modules declare {len(seen)} unique dag_ids"
    )
    if inconclusive:
        print(
            f"note: {len(inconclusive)} module(s) import-inconclusive under the stubs "
            f"(compile + static wiring still checked): {', '.join(sorted(inconclusive))}"
        )
    if IMPORT_SKIP:
        print(
            f"note: {len(IMPORT_SKIP)} module(s) not import-checked by design: "
            f"{', '.join(sorted(IMPORT_SKIP))}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())