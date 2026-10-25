#!/usr/bin/env python3
"""
check_dag_registry.py — can a file the repo does not track win the DAG parse?
============================================================================

    python3 airflow/dags/tools/check_dag_registry.py                  # static
    python3 airflow/dags/tools/check_dag_registry.py --airflow        # + the live DagBag
    docker exec airflow-worker python /opt/airflow/dags/tools/check_dag_registry.py

Exit 0 = every DAG the bundle can parse belongs to a file the repo tracks, and
         the DagBag attributes each dag_id to the file that declares it.
Exit 1 = a defect; every one is named with the path and the dag_id.
Exit 2 = the check could not run (no git, unreadable dags dir, no declaration
         found at all — a check that sees nothing must not report "clean").
Exit 3 = `--airflow` was asked for and the live DagBag could not be read. This is
         deliberately DISTINCT from 0 and 1 for the reason check_manifest_
         matches_files.py gives: a gate that cannot read its input must not
         report the same verdict as a gate that found nothing.

WHY THIS EXISTS (t_e6b60a6b)
----------------------------
CT107, 2026-10-25. `/opt/airflow/dags` held an untracked copy of the ingest DAG
left behind by an earlier probe:

    /opt/airflow/dags/_t_b332c9f7/grocery_ingest_api.py    2026-10-04  164546 B
    /opt/airflow/dags/grocery_ingest_api.py                2026-10-25  225815 B

Both declare `dag_id='grocery_ingest_api'`. A fix was deployed to the tracked
file and the DAG triggered; the worker log said

    "Filling up the DagBag from /opt/airflow/dags/_t_b332c9f7/grocery_ingest_api.py"

so the run executed four-week-old code, reported success, and the fix under test
never ran. `dbt`, the ingest's own reconciliation, `git log` and `git status` on
tracked files all stayed green — the copy is untracked and lives under the DAG
mount, so nothing else in the stack can see it.

That is the exact failure the e2e full-cycle test exists to prevent: a green
pipeline running old code is indistinguishable from a green pipeline running the
fix. Airflow raises no error for this; whichever file the DagBag parses last owns
the dag_id.

The same blindness has a second shape, and CT107 is in it right now. Airflow 3
attributes a DAG to the file whose import *constructed* it, so a test script that
loads a DAG module by path adopts that DAG. Measured on CT107 before this check
existed: the metadata db recorded

    grocery_ingest_api → /opt/airflow/dags/tests/test_absent_routes.py

i.e. the platform's record of "the code this DAG runs" named a test file. The
tasks were the right ones (the test executed the real module), but the parse path
in every log line, the code view and the dag_code snapshot all pointed at a file
that declares no DAG — which is precisely the signal an operator reads to answer
"did my deploy take?". `tests/` and `tools/` are pruned from the bundle in
`.airflowignore` for that reason, and this check asserts the attribution holds
rather than trusting that it does.

WHAT IT CHECKS
--------------
A. STATIC (no Airflow, no database — always runs)

   1. UNTRACKED SHADOW. For every `*.py` under the DAG root that is not in the
      repo's index at HEAD, extract the dag_ids it declares. If one is also
      declared by a tracked file, FAIL: that is a file which can win the parse.
   2. DUPLICATE DECLARATION among tracked files. Two tracked files declaring the
      same dag_id make the winner a parse-order detail. FAIL.
   3. PHANTOM (warn, or FAIL under --strict). An untracked file declaring a
      dag_id no tracked file declares still registers a DAG — untracked code the
      scheduler will run. It cannot shadow anything, so it does not fail a gate
      by default; it is printed and --strict promotes it.
   4. MENTION (warn, or FAIL under --strict). An untracked file carrying a
      `dag_id=` / `"dag_id":` literal for a live dag_id without constructing a
      DAG. Not provably a shadow (proving it would mean executing an untracked
      file, which this check does not do), so it is reported loudly instead.

   "Declares" is decided by the AST, not by grep: a `DAG(...)`/`build_dag(...)`
   call (every DAG in this repo is built by `pipeline_dag.build_dag`, usually as
   `with build_dag(dag_id="grocery_ingest_api", ...)`), the `@dag(...)` decorator
   form, module-level string constants passed through, and `**params` where
   `params` is a module-level dict carrying `"dag_id"`. A file that does not
   parse falls back to a regex and is marked as such in its evidence line.

B. LIVE (--airflow: one `docker exec … psql` against the metadata db)

   For each dag_id the platform has registered, the recorded `fileloc` must be a
   tracked file AND must be a file that declares that dag_id. This is the
   assertion the incident asked for ("the DAG the last run executed is the
   tracked one"): it reads the row the scheduler runs from, so it is the platform's
   own answer, not this script's inference. `is_stale` is reported when the dag
   processor has not re-parsed since a file changed — the recorded `fileloc` is
   then pre-change, and after editing `.airflowignore` or retiring a copy the fix
   is `docker exec airflow-scheduler airflow dags reserialize`.

WHAT IT DOES NOT DO
-------------------
* It does not execute DAG files, import Airflow, or write anything. Exit 1 is a
  finding about files on disk and rows in the metadata db; both are read-only.
* It does not retire the copy for you. The repair is `mv` out of the DAG root
  (never `rm` — a stale copy is evidence, and `/tmp` keeps it recoverable), then
  reserialize.
* It cannot see a shadow that declares its dag_id only at runtime (built from a
  value not in the module). The live layer catches that shape: whatever file the
  DagBag attributes the dag_id to must be the declaring file.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
import sys
from pathlib import Path

EXIT_OK = 0
EXIT_DEFECT = 1
EXIT_UNRUNNABLE = 2
EXIT_NO_LIVE = 3

# The factories that construct a DAG in this deployment. `build_dag` is
# pipeline_dag.build_dag; `DAG`/`dag` are Airflow's own class and decorator.
DAG_FACTORIES = {"DAG", "dag", "build_dag"}

DEFAULT_CONTAINER_DAGS_ROOT = "/opt/airflow/dags"


class Unrunnable(Exception):
    """The check cannot see its input, so it cannot pass or fail it."""


# --- git ---------------------------------------------------------------------

def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        # A slot's checkout is owned by the provisioning uid and read by root, so
        # `git` refuses it as "dubious ownership" without this.
        ["git", "-c", "safe.directory=*", "-C", str(repo), *args],
        capture_output=True, text=True,
    )
    if proc.returncode != 0:
        raise Unrunnable(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.stdout


def repo_root(dags_dir: Path, explicit: str | None) -> Path:
    if explicit:
        return Path(explicit).resolve()
    try:
        return Path(_git(dags_dir, "rev-parse", "--show-toplevel").strip()).resolve()
    except Unrunnable as exc:
        raise Unrunnable(
            f"cannot find the git checkout that owns {dags_dir} ({exc}). Pass --repo "
            "or run where the DAG files are inside their repo."
        ) from exc


def head_sha(repo: Path) -> str:
    try:
        return _git(repo, "rev-parse", "--short", "HEAD").strip()
    except Unrunnable:
        return "(no HEAD)"


def tracked_files(repo: Path, prefix: str) -> set[str]:
    """Paths under `prefix` the repo tracks, relative to `prefix`.

    HEAD and the index are both consulted on purpose: HEAD is what a slot runs,
    and the index is what a developer who has just `git add`ed a new DAG has.
    A file in either one is a file the repo knows about.
    """
    found: set[str] = set()
    errors = []
    for args in (("ls-tree", "-r", "--name-only", "HEAD", "--", prefix),
                 ("ls-files", "--cached", "--", prefix)):
        try:
            out = _git(repo, *args)
        except Unrunnable as exc:
            errors.append(str(exc))
            continue
        for line in out.splitlines():
            line = line.strip()
            if line.startswith(prefix + "/"):
                found.add(line[len(prefix) + 1:])
    if not found and errors:
        raise Unrunnable("; ".join(errors))
    return found


# --- declaration extraction --------------------------------------------------

def _factory_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _is_factory(func: ast.expr) -> bool:
    name = _factory_name(func)
    if not name:
        return False
    return name.rsplit(".", 1)[-1] in DAG_FACTORIES


def _string_value(node, const_strs, const_dicts) -> str | None:
    """Resolve a node that should be a dag_id to a literal string."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in const_strs:
            return const_strs[node.id]
        return const_dicts.get(node.id)
    if isinstance(node, ast.Dict):
        return _dict_dag_id(node, const_strs)
    return None


def _dict_dag_id(node: ast.Dict, const_strs) -> str | None:
    for key, value in zip(node.keys, node.values):
        if isinstance(key, ast.Constant) and key.value == "dag_id":
            return _string_value(value, const_strs, {})
    return None


def _module_constants(tree: ast.Module):
    """Module-level `X = "literal"` and `X = {"dag_id": "literal", …}`."""
    const_strs: dict[str, str] = {}
    const_dicts: dict[str, str] = {}
    for node in tree.body:
        targets = []
        value = None
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign):
            targets, value = [node.target], node.value
        if value is None:
            continue
        for target in targets:
            if not isinstance(target, ast.Name):
                continue
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                const_strs[target.id] = value.value
            elif isinstance(value, ast.Dict):
                dag_id = _dict_dag_id(value, const_strs)
                if dag_id:
                    const_dicts[target.id] = dag_id
    return const_strs, const_dicts


def scan_source(source: str, label: str) -> dict:
    """Extract the dag_ids `source` declares, and the ones it merely mentions.

    Returns {"declared": {dag_id: evidence}, "mentioned": {dag_id: evidence},
             "error": str|None}.
    """
    result: dict = {"declared": {}, "mentioned": {}, "error": None}
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        # A file the DagBag cannot import cannot register a DAG, but it may be a
        # half-written copy of one. Report what a grep can see and say so.
        result["error"] = f"{type(exc).__name__}: {exc.msg} (line {exc.lineno})"
        import re
        for match in re.finditer(r"""dag_id\s*=\s*['"]([A-Za-z0-9_.\-]+)['"]""", source):
            line = source.count("\n", 0, match.start()) + 1
            result["declared"].setdefault(
                match.group(1), f"line {line}: regex fallback (file does not parse)")
        return result

    const_strs, const_dicts = _module_constants(tree)

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_factory(node.func):
            evidence = f"line {node.lineno}: {_factory_name(node.func)}(…)"
            for keyword in node.keywords:
                if keyword.arg == "dag_id" or keyword.arg is None:  # dag_id= / **params
                    dag_id = _string_value(keyword.value, const_strs, const_dicts)
                    if dag_id:
                        result["declared"].setdefault(dag_id, evidence)
            if node.args:  # build_dag("grocery_freshness", …) / DAG("x", …)
                dag_id = _string_value(node.args[0], const_strs, const_dicts)
                if dag_id:
                    result["declared"].setdefault(dag_id, evidence)

        # Anything else that names a dag_id: a registry dict, a lookup call, a
        # fixture. Reported, never used to prove a shadow.
        elif isinstance(node, ast.Call):
            for keyword in node.keywords:
                if keyword.arg == "dag_id":
                    dag_id = _string_value(keyword.value, const_strs, const_dicts)
                    if dag_id:
                        result["mentioned"].setdefault(
                            dag_id, f"line {node.lineno}: dag_id= argument")
        elif isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values):
                if isinstance(key, ast.Constant) and key.value == "dag_id":
                    dag_id = _string_value(value, const_strs, const_dicts)
                    if dag_id:
                        result["mentioned"].setdefault(
                            dag_id, f"line {node.lineno}: \"dag_id\" key")
    return result


def py_files(root: Path) -> list[Path]:
    return sorted(
        path for path in root.rglob("*.py")
        if path.is_file() and "__pycache__" not in path.parts
    )


# --- the live DagBag ---------------------------------------------------------

def live_dag_filelocs(pg_container: str, pg_db: str, timeout: int = 60) -> dict[str, dict]:
    """`dag.fileloc` per dag_id — the row the scheduler runs from."""
    query = "select dag_id, fileloc, is_stale from dag order by dag_id"
    proc = subprocess.run(
        ["docker", "exec", pg_container,
         "psql", "-U", "postgres", "-d", pg_db, "-tAF|", "-c", query],
        capture_output=True, text=True, timeout=timeout,
    )
    if proc.returncode != 0:
        raise Unrunnable(
            f"cannot read the Airflow metadata db (`docker exec {pg_container} psql -d "
            f"{pg_db}`): {proc.stderr.strip() or proc.stdout.strip()}"
        )
    live: dict[str, dict] = {}
    for line in proc.stdout.splitlines():
        parts = line.split("|")
        if len(parts) < 2 or not parts[0]:
            continue
        dag_id, fileloc = parts[0], parts[1]
        stale = len(parts) > 2 and parts[2].strip() in ("t", "true", "True")
        live[dag_id] = {"fileloc": fileloc, "stale": stale}
    return live


# --- verdict -----------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Assert that every DAG the bundle can parse is a tracked file, "
                    "and that the DagBag attributes each dag_id to the file that "
                    "declares it.",
    )
    parser.add_argument("--dags-dir", default=None,
                        help="the DAG root to scan (default: the airflow/dags directory "
                             "this script lives in, or $AIRFLOW_DAGS_DIR)")
    parser.add_argument("--repo", default=None,
                        help="the git checkout that owns --dags-dir (default: derived "
                             "from git)")
    parser.add_argument("--airflow", action="store_true",
                        help="also check the live DagBag attribution (reads the "
                             "metadata db through `docker exec`)")
    parser.add_argument("--pg-container", default="postgres")
    parser.add_argument("--pg-db", default="airflow")
    parser.add_argument("--container-dags-root", default=DEFAULT_CONTAINER_DAGS_ROOT,
                        help="where --dags-dir is mounted inside the containers")
    parser.add_argument("--allow-live-skip", action="store_true",
                        help="turn an unreadable live DagBag (exit 3) into a warning "
                             "instead of a refusal")
    parser.add_argument("--strict", action="store_true",
                        help="promote PHANTOM and MENTION findings to defects")
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    args = parser.parse_args(argv)

    try:
        dags_dir = Path(args.dags_dir or
                        os.environ.get("AIRFLOW_DAGS_DIR") or
                        Path(__file__).resolve().parents[1]).resolve()
        if not dags_dir.is_dir():
            raise Unrunnable(f"the DAG root does not exist: {dags_dir}")
        repo = repo_root(dags_dir, args.repo)
        try:
            prefix = dags_dir.relative_to(repo).as_posix()
        except ValueError as exc:
            raise Unrunnable(
                f"{dags_dir} is not inside the checkout {repo}; the tracked set is "
                "unreadable from here. Pass --repo or --dags-dir."
            ) from exc
        tracked = tracked_files(repo, prefix)
    except Unrunnable as exc:
        print(f"UNRUNNABLE: {exc}", file=sys.stderr)
        print("Refusing to certify the DAG bundle.", file=sys.stderr)
        return EXIT_UNRUNNABLE

    on_disk = py_files(dags_dir)
    scans: dict[str, dict] = {}
    for path in on_disk:
        rel = path.relative_to(dags_dir).as_posix()
        try:
            source = path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            scans[rel] = {"declared": {}, "mentioned": {}, "error": f"unreadable: {exc}"}
            continue
        scans[rel] = scan_source(source, rel)

    tracked_py = {rel for rel in scans if rel in tracked}
    untracked_py = sorted(rel for rel in scans if rel not in tracked)

    # dag_id → the tracked files that declare it
    declarers: dict[str, list[str]] = {}
    for rel in sorted(tracked_py):
        for dag_id in scans[rel]["declared"]:
            declarers.setdefault(dag_id, []).append(rel)

    if not declarers:
        print(f"UNRUNNABLE: no file under {dags_dir} declares a DAG "
              f"({len(tracked_py)} tracked .py scanned). A check that finds nothing "
              "must not report clean.", file=sys.stderr)
        return EXIT_UNRUNNABLE

    defects: list[str] = []
    shadows: list[dict] = []
    phantoms: list[dict] = []
    mentions: list[dict] = []
    notes: list[str] = []

    for dag_id, files in sorted(declarers.items()):
        if len(files) > 1:
            defects.append(
                f"DUPLICATE  {dag_id} is declared by {len(files)} tracked files "
                f"({', '.join(files)}) — which one owns the dag_id is a parse-order "
                "detail"
            )

    for rel in untracked_py:
        scan = scans[rel]
        for dag_id, evidence in sorted(scan["declared"].items()):
            entry = {"path": rel, "dag_id": dag_id, "evidence": evidence,
                     "tracked_declarers": declarers.get(dag_id, [])}
            if dag_id in declarers:
                shadows.append(entry)
                defects.append(
                    f"SHADOW     {rel} declares dag_id={dag_id} — "
                    f"{'/'.join(declarers[dag_id])} also declares it, and Airflow "
                    f"gives the id to whichever file it parses last ({evidence})"
                )
            else:
                phantoms.append(entry)
                message = (f"PHANTOM    {rel} declares dag_id={dag_id}, which no "
                           f"tracked file declares — the scheduler will run "
                           f"untracked code ({evidence})")
                (defects if args.strict else notes).append(message)
        for dag_id, evidence in sorted(scan["mentioned"].items()):
            if dag_id in declarers:
                mentions.append({"path": rel, "dag_id": dag_id, "evidence": evidence})
                message = (f"MENTION    {rel} names dag_id={dag_id} without building "
                           f"a DAG ({evidence}); unproven shadow — retire the file "
                           f"if it is a stale copy")
                (defects if args.strict else notes).append(message)

    live_report: list[str] = []
    live_error: str | None = None
    if args.airflow:
        try:
            live = live_dag_filelocs(args.pg_container, args.pg_db)
        except (Unrunnable, subprocess.TimeoutExpired) as exc:
            live_error = str(exc)
            live = {}
        root = args.container_dags_root.rstrip("/")
        for dag_id, row in sorted(live.items()):
            fileloc = row["fileloc"]
            rel = fileloc[len(root) + 1:] if fileloc.startswith(root + "/") else fileloc
            declaring = [r for r, s in scans.items() if dag_id in s["declared"]]
            tracked_declaring = [r for r in declaring if r in tracked]
            if rel not in tracked:
                defects.append(
                    f"LIVE       {dag_id} is attributed to {fileloc}, which the repo "
                    "does not track — the run executes a file no commit contains"
                )
                live_report.append(f"LIVE SHADOW  {dag_id} → {fileloc} (untracked)")
            elif declaring and rel not in declaring:
                defects.append(
                    f"LIVE       {dag_id} is attributed to {fileloc}, which does not "
                    f"declare it ({dag_id} is declared by "
                    f"{', '.join(tracked_declaring) or 'no tracked file'}) — the "
                    "parse path in every log line names the wrong file"
                )
                live_report.append(
                    f"LIVE WRONG   {dag_id} → {fileloc} (declared by "
                    f"{', '.join(tracked_declaring) or 'no tracked file'})")
            elif not declaring:
                live_report.append(
                    f"LIVE UNKNOWN {dag_id} → {fileloc} (no declaration found in "
                    "the scanned sources)")
            else:
                live_report.append(f"LIVE ok      {dag_id} → {rel}")
            if row["stale"]:
                notes.append(
                    f"STALE      the dag processor has not re-parsed {dag_id} since "
                    "a file changed; the recorded fileloc may be pre-change "
                    "(fix: docker exec airflow-scheduler airflow dags reserialize)"
                )
        for dag_id in sorted(declarers):
            if dag_id not in live:
                notes.append(
                    f"UNREGISTERED {dag_id} is declared by "
                    f"{'/'.join(declarers[dag_id])} but the platform has no row for "
                    "it — an import error, or an .airflowignore that prunes the file"
                )

    payload = {
        "dags_dir": str(dags_dir),
        "repo": str(repo),
        "head": head_sha(repo),
        "tracked_py": len(tracked_py),
        "untracked_py": untracked_py,
        "declared_dag_ids": {k: v for k, v in sorted(declarers.items())},
        "shadows": shadows,
        "phantoms": phantoms,
        "mentions": mentions,
        "live": live_report,
        "live_error": live_error,
        "notes": notes,
        "defects": defects,
        "verdict": "defect" if defects else ("unverified" if live_error else "clean"),
    }

    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        print(f"dags dir          : {dags_dir}")
        print(f"repo              : {repo} (HEAD {payload['head']})")
        print(f"tracked .py       : {len(tracked_py)} of {len(scans)} on disk")
        print(f"untracked .py     : {len(untracked_py)}"
              + (f" ({', '.join(untracked_py)})" if untracked_py else ""))
        print(f"declared dag_ids  : {len(declarers)} "
              f"({', '.join(sorted(declarers))})")
        for rel in sorted(tracked_py):
            if scans[rel]["error"]:
                print(f"  UNPARSEABLE {rel}: {scans[rel]['error']}")
        if live_report:
            print("live DagBag       :")
            for line in live_report:
                print(f"  {line}")
        for line in notes:
            print(f"NOTE  {line}")
        for line in defects:
            print(f"FAIL  {line}")
        print(f"defects           : {len(defects)}")
        # stdout is block-buffered when a gate captures it (`> out 2>&1`), so the
        # stderr block below would otherwise print ABOVE the report it explains.
        sys.stdout.flush()
        if defects:
            print(
                "\nA file in the DAG bundle that the repo does not track declares a\n"
                "dag_id a tracked file also declares (or the DagBag attributes a\n"
                "dag_id to the wrong file). Airflow will hand the dag_id to whichever\n"
                "file it parses last, silently: a deploy can execute old code and\n"
                "report success. Repair:\n"
                "  mv <the untracked path> /tmp/retired_dags_$(date +%s)/\n"
                "  docker exec airflow-scheduler airflow dags reserialize\n"
                "then re-run this check. Never `rm` the copy — it is the evidence.",
                file=sys.stderr,
            )
        if live_error and not args.allow_live_skip:
            print(f"\nUNVERIFIABLE: the live DagBag could not be read: {live_error}",
                  file=sys.stderr)
            print("This check cannot certify the bundle. Refusing to pass.",
                  file=sys.stderr)
            return EXIT_NO_LIVE
        if live_error:
            print(f"WARN  the live DagBag could not be read (--allow-live-skip): "
                  f"{live_error}")

    if defects:
        return EXIT_DEFECT
    if live_error and not args.allow_live_skip:
        return EXIT_NO_LIVE
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
