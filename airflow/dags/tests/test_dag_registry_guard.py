#!/usr/bin/env python3
"""
Tests for tools/check_dag_registry.py — the shadow-DAG gate (t_e6b60a6b)
=======================================================================

    python3 airflow/dags/tests/test_dag_registry_guard.py
    docker exec airflow-worker python /opt/airflow/dags/tests/test_dag_registry_guard.py

No pytest, no Airflow, no database: the static layer's whole job is to read a
directory and a git index, so the tests build a throwaway repo and assert the
exit code and the named finding. Each case is the shape a slot has actually been
in, or the shape a gate must not mistake for one:

  1  clean tree                                    -> 0
  2  UNTRACKED COPY of a tracked DAG file           -> 1, SHADOW + both paths
  3  untracked file declaring a new dag_id          -> 0 NOTE, 1 with --strict
  4  untracked file only NAMING a live dag_id       -> 0 NOTE, 1 with --strict
  5  two TRACKED files declaring one dag_id         -> 1, DUPLICATE
  6  a tracked DAG file edited on disk              -> 0 (still tracked)
  7  untracked file that does not parse, with a     -> 1 (regex fallback still
     dag_id literal                                    sees the declaration)
  8  a bundle where nothing declares a DAG          -> 2 (cannot certify)
  9  a DAG root that does not exist                 -> 2
 10  a NEW DAG file that is `git add`ed, not
     committed                                      -> 0 (the index counts)

The DAG shapes are the ones this repo actually uses: `with build_dag(dag_id=…)`
(pipeline_dag.build_dag), `DAG(**params)` where a module-level dict carries the
dag_id, and the `@dag(...)` decorator.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve()
TOOL = HERE.parents[1] / "tools" / "check_dag_registry.py"

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    if ok:
        PASS.append(name)
        print(f"PASS  {name}")
    else:
        FAIL.append(name)
        print(f"FAIL  {name}" + (f" — {detail}" if detail else ""))


def git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True,
                   capture_output=True, text=True)


def write(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")


DAG_INGEST = '''\
from pipeline_dag import build_dag

with build_dag(dag_id="grocery_ingest_api", schedule=None) as dag:
    pass
'''

DAG_DBT = '''\
from airflow import DAG

params = {"dag_id": "grocery_dbt", "schedule": None}
dag = DAG(**params)
'''

DAG_FRESHNESS = '''\
from airflow.decorators import dag

@dag(dag_id="grocery_freshness", schedule=None)
def build():
    pass
'''


def build_repo(root: Path) -> Path:
    """A checkout whose airflow/dags holds three tracked DAG files."""
    repo = root / "repo"
    dags = repo / "airflow" / "dags"
    write(dags / "grocery_ingest_api.py", DAG_INGEST)
    write(dags / "grocery_dbt.py", DAG_DBT)
    write(dags / "grocery_freshness.py", DAG_FRESHNESS)
    write(dags / "tools" / "helper.py", "DAG_FACTORY = 'not a dag'\n")
    git(repo, "init", "-q")
    git(repo, "add", "-A")
    git(repo, "-c", "user.email=t@t", "-c", "user.name=t",
        "commit", "-qm", "seed")
    return dags


def run(dags: Path, *extra: str) -> tuple[int, str, str]:
    proc = subprocess.run(
        [sys.executable, str(TOOL), "--dags-dir", str(dags), *extra],
        capture_output=True, text=True,
    )
    return proc.returncode, proc.stdout, proc.stderr


def main() -> int:
    if not TOOL.is_file():
        print(f"cannot find {TOOL}")
        return 2

    work = Path(tempfile.mkdtemp(prefix="dagreg_"))

    def fresh(name: str) -> Path:
        # A unique parent per case: `git init` refuses a directory it already owns,
        # and no case may inherit another's untracked files.
        target = work / name
        target.mkdir()
        return build_repo(target)

    try:
        # 1 — clean.
        dags = fresh("clean")
        rc, out, err = run(dags)
        check("1 clean bundle exits 0", rc == 0, f"rc={rc} {out}{err}")
        check("1 names the five-minute fact: the declared dag_ids",
              "grocery_ingest_api" in out and "grocery_dbt" in out
              and "grocery_freshness" in out, out)
        check("1 the dict-params and the decorator forms are both read",
              "declared dag_ids  : 3" in out, out)

        # 2 — the exact incident: an untracked copy of a tracked DAG file.
        dags = fresh("shadow")
        write(dags / "_t_b332c9f7" / "grocery_ingest_api.py", DAG_INGEST)
        rc, out, err = run(dags)
        check("2 untracked copy of a tracked DAG exits 1", rc == 1, f"rc={rc} {out}{err}")
        check("2 the finding names the copy and the tracked file",
              "_t_b332c9f7/grocery_ingest_api.py" in out + err
              and "grocery_ingest_api.py also declares it" in out + err,
              out + err)
        check("2 the repair is printed, not just the defect",
              "reserialize" in err and "mv " in err, err)

        # 3 — an untracked file declaring a dag_id no tracked file has: phantom.
        dags = fresh("phantom")
        write(dags / "_t_probe" / "probe_dag.py",
              'from pipeline_dag import build_dag\n\n'
              'with build_dag(dag_id="probe_only", schedule=None) as dag:\n    pass\n')
        rc, out, err = run(dags)
        check("3 phantom dag_id does not fail a plain run", rc == 0, f"rc={rc} {out}{err}")
        check("3 ...but it is reported", "PHANTOM" in out, out)
        rc, out, err = run(dags, "--strict")
        check("3 --strict promotes the phantom to a defect", rc == 1, f"rc={rc} {out}{err}")

        # 4 — an untracked file that only names a live dag_id (no DAG built).
        dags = fresh("mention")
        write(dags / "_t_probe" / "probe_test.py",
              'TARGET = {"dag_id": "grocery_dbt"}\n')
        rc, out, err = run(dags)
        check("4 mention-only does not fail a plain run", rc == 0, f"rc={rc} {out}{err}")
        check("4 ...but it is reported with its evidence", "MENTION" in out, out)
        rc, out, err = run(dags, "--strict")
        check("4 --strict promotes the mention", rc == 1, f"rc={rc} {out}{err}")

        # 5 — two TRACKED files declaring one dag_id: the repo's own defect.
        dags = fresh("duplicate")
        write(dags / "grocery_dbt_copy.py", DAG_DBT)
        git(dags.parent, "add", "-A")
        git(dags.parent, "-c", "user.email=t@t", "-c", "user.name=t",
            "commit", "-qm", "dup")
        rc, out, err = run(dags)
        check("5 duplicate declaration between tracked files exits 1",
              rc == 1 and "DUPLICATE" in out, f"rc={rc} {out}{err}")

        # 6 — a tracked file edited on disk is still tracked: not a shadow.
        dags = fresh("edited")
        write(dags / "grocery_ingest_api.py", DAG_INGEST + "\n# edited\n")
        rc, out, err = run(dags)
        check("6 a modified tracked file is not a defect", rc == 0, f"rc={rc} {out}{err}")

        # 7 — an untracked copy that does not even parse still holds the dag_id.
        dags = fresh("syntax")
        write(dags / "_t_half" / "grocery_ingest_api.py",
              'with build_dag(\n    dag_id="grocery_ingest_api",\n')
        rc, out, err = run(dags)
        check("7 an unparseable untracked copy still fails", rc == 1, f"rc={rc} {out}{err}")
        check("7 ...and says the evidence is the regex fallback",
              "regex fallback" in out, out)

        # 8 — nothing declares a DAG: the check must refuse, not pass.
        empty = work / "empty"
        write(empty / "airflow" / "dags" / "notes.py", "X = 1\n")
        git(empty, "init", "-q")
        git(empty, "add", "-A")
        git(empty, "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "seed")
        rc, out, err = run(empty / "airflow" / "dags")
        check("8 a bundle with no DAG refuses (exit 2)", rc == 2, f"rc={rc} {out}{err}")

        # 9 — an unreadable DAG root is a refusal, not a pass.
        rc, out, err = run(work / "does-not-exist")
        check("9 a missing DAG root refuses (exit 2)", rc == 2, f"rc={rc} {out}{err}")

        # 10 — a new DAG file that is staged but not committed is tracked.
        dags = fresh("staged")
        write(dags / "grocery_new.py",
              'from pipeline_dag import build_dag\n\n'
              'with build_dag(dag_id="grocery_new", schedule=None) as dag:\n    pass\n')
        rc, out, err = run(dags)
        check("10 an untracked new DAG is a phantom until `git add`",
              rc == 0 and "PHANTOM" in out, f"rc={rc} {out}{err}")
        git(dags.parent, "add", "dags/grocery_new.py")
        rc, out, err = run(dags)
        check("10 ...and the index counts once added", rc == 0 and "PHANTOM" not in out,
              f"rc={rc} {out}{err}")
    finally:
        shutil.rmtree(work, ignore_errors=True)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
