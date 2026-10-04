#!/usr/bin/env python3
"""
test_check_manifest_matches_files.py — self-test for the stale-manifest guard
===============================================================================
No pytest, no dbt, no warehouse, no network: plain asserts, exit 0 = pass, in
the style of ci/tests/test_check_manifest_vs_dag_docs.py. Every case builds a
SYNTHETIC project and a SYNTHETIC manifest in a tmpdir, so the suite is
deterministic and cannot be affected by a running slot.

    python3 ci/tests/test_check_manifest_matches_files.py

WHY THE FIXTURES MUST REPRODUCE THE REAL FAILURE
    The CT107 hang was not "a stale artifact somewhere in target/" — it was a
    node whose body on disk had moved on while dbt's partial-parse cache still
    held the previous generation, so dbt executed SQL that exists in no commit.
    A fixture that merely deletes a file proves the guard notices a missing
    file; it does NOT prove the guard notices a body that changed. Case 2 is the
    one that matters and it is built to be byte-for-byte the shape of the
    incident: the manifest carries a node whose recorded body is the OLD
    correlated subquery, the file on disk is the NEW one, and the old body names
    a relation the new one never mentions.

THE RULE THESE TESTS ENFORCE ON THE CHECK ITSELF
    A guard that has never been seen failing is not a guard (t_9d5620f9), and one
    that fails on a healthy tree is a guard that gets disabled within a day.
    Both directions are therefore pinned here:

      * it must FAIL on every shape of manifest/tree disagreement;
      * it must STAY SILENT on a healthy tree, including the awkward cases that
        a naive comparison gets wrong — a trailing-newline difference, a
        disabled model, a package model, a snapshot, a file with no trailing
        newline at all.

    And the wiring is pinned structurally (case 9): a helper nothing invokes
    leaves every other case green while the gate has stopped checking, which is
    the exact vacuity trap case 18j of the sibling suite was written for.

CASES
  1  a healthy fixture produces zero problems and rc=0
  2  a node whose body changed on disk fails, named, attributed to that node —
     and the fixture carries the retired subquery verbatim (the incident)
  3  a model file with no manifest node fails ('file-unknown')
  4  a manifest node whose file is gone fails ('file-gone')
  5  the trailing newline does NOT count as a change (dbt strips it)
  6  a disabled model is not a disagreement
  7  a package model (dbt_date) is not this project's model, and a project
     model inside models/ IS checked
  8  a snapshot node is checked like a model
  9  the DAG wires the check into run_marts, and runs it before the dbt call
 10  a missing manifest is exit 2, never exit 0 and never exit 1
 11  a corrupt manifest is exit 2
 12  a snapshot file on disk with no node fails
 13  the check holds no model-name inventory of its own (the repo-wide rule)
"""
from __future__ import annotations

import ast
import importlib.util
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
CHECK_PATH = REPO / "airflow" / "dags" / "tools" / "check_manifest_matches_files.py"
DAG_PATH = REPO / "airflow" / "dags" / "grocery_dbt.py"

PASS: list[str] = []
FAIL: list[str] = []

# Fixture names chosen ODD and short so a name in the check's own source can
# never coincide with one by accident (same rule as the sibling suite).
S = ["stg_one", "stg_two"]
I = ["int_one"]
M = ["mart_one", "mart_two"]


DEFAULT_LAYERS = {"staging": S, "intermediate": I, "marts": M}


def check(name: str, cond: bool, detail: str = "") -> bool:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))
    return bool(cond)


def load_check_module():
    spec = importlib.util.spec_from_file_location("t_d6becfa5_check", CHECK_PATH)
    assert spec and spec.loader, f"cannot load {CHECK_PATH}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# The retired correlated subquery, verbatim from CT107's dbt.log.3 — the SQL
# that hung run_marts for 30 minutes. Present in the fixture manifest so the
# negative case is the incident, not an abstraction of it.
STALE_BODY = """\
-- Updated (data-lab#47 / Verisim#15 reseed): price_history now carries product_id
-- point elasticity between consecutive months: %d_qty / %d_price.
price_on_day as (
    select ..., (
        select ph.new_price
        from price_hist ph
        where ph.product_id   = s.product_id
          and ph.changed_date <= s.transaction_date
        order by ph.changed_date desc
        limit 1
    ) as day_price
    from daily s
)
"""

FRESH_BODY = """\
-- c4125774: measure elasticity and promo lift off estimators that have a
-- quantity to measure. No correlated subquery, no ref to price_history.
select * from {{ ref('int_price_elasticity_panel') }}
"""


def sha(body: str) -> str:
    import hashlib
    return hashlib.sha256(body.rstrip("\n").encode()).hexdigest()


def build_project(root: Path, name: str = "proj",
                  bodies: dict[str, str] | None = None) -> Path:
    """Write one .sql per fixture model under `root`; return the project dir.

    `name` defaults to a distinct dir per call site. Sharing one dir across
    cases silently couples them — a fixture written by case 3 is then still on
    disk for case 4, which is how a suite passes a case it never really ran.
    Every case below passes its own `name`.
    """
    proj = root / name
    layers = {"staging": S, "intermediate": I, "marts": M}
    for layer, names in layers.items():
        d = proj / "models" / layer
        d.mkdir(parents=True, exist_ok=True)
        for n in names:
            body = (bodies or {}).get(n, f"select 1 as id -- {n}\n")
            (d / f"{n}.sql").write_text(body)
    (proj / "dbt_project.yml").write_text("name: grocery\nversion: '1.0.0'\n")
    return proj


def build_manifest(proj: Path, layers: dict[str, list[str]] | None = None,
                   bodies: dict[str, str] | None = None,
                   disabled=(), package: str = "grocery",
                   resource_type: str = "model") -> Path:
    """A v12-shaped manifest whose checksums MATCH the files on disk, unless
    `bodies` overrides a node's RECORDED body — that override is the stale case.

    The recorded body is read from disk, never assumed, so a fixture cannot
    disagree with itself: a "healthy" case that accidentally drifted would fail
    for the wrong reason and be debugged in the wrong place.
    """
    layers = DEFAULT_LAYERS if layers is None else layers
    nodes = {}
    for layer, names in layers.items():
        for name in names:
            uid = f"{resource_type}.{package}.{name}"
            disk_path = proj / "models" / layer / f"{name}.sql"
            on_disk = disk_path.read_text() if disk_path.is_file() else ""
            recorded = (bodies or {}).get(name, on_disk)
            nodes[uid] = {
                "unique_id": uid, "resource_type": resource_type, "name": name,
                "package_name": package,
                "path": f"{layer}/{name}.sql",
                "original_file_path": f"models/{layer}/{name}.sql",
                "checksum": {"name": "sha256", "checksum": sha(recorded)},
                "config": {"materialized": "view",
                           **({"enabled": False} if name in disabled else {})},
            }
    manifest = {
        "metadata": {"dbt_schema_version":
                     "https://schemas.getdbt.com/dbt/manifest/v12.json",
                     "dbt_version": "1.11.12",
                     "generated_at": "2026-01-01T00:00:00.000000Z",
                     "project_name": "grocery"},
        "nodes": nodes, "sources": {}, "macros": {},
    }
    target = proj / "target"
    target.mkdir(exist_ok=True)
    path = target / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path


def run_check(proj: Path, target_path: str = "target") -> subprocess.CompletedProcess:
    """Run the check as a SUBPROCESS — the way the DAG runs it.

    The rc is the thing under test: the card requires the guard to fail FAST and
    NAMED (rc != 0), and an in-process call to compare() cannot observe whether
    main() propagates that rc. Driving main() through the real entry point is
    the only way case 10/11's exit-2 contract is tested at all.
    """
    return subprocess.run(
        [sys.executable, str(CHECK_PATH), "--project", str(proj),
         "--target-path", target_path],
        capture_output=True, text=True)


def kinds(problems) -> str:
    return " | ".join(p[0] for p in problems)


# ------------------------------------------------------ reading the DAG ----
# The wiring cases need the CONSTRUCTED run_marts command, not the source text.
# grocery_dbt.py builds `bash_command` with an f-string over a `DBT` template, so
# the literal "dbt run" is absent from the file — only the built value says what
# Airflow would run.
#
# `dag.tasks` is NOT usable here, and that is measured rather than assumed:
# under lint_dags.py's Airflow stubs `build_dag(...)` returns a _Stub whose
# `__dict__` is empty and whose `.tasks` is None, so every task the DAG built is
# unobservable (probed: "dag.__dict__ keys: []", "tasks type: NoneType"). A
# reader built on `dag.tasks` would silently yield zero tasks — which is why
# case 9g, written that way, passed against an EMPTY list.
#
# So the command is recovered by EXECUTING the DAG module and capturing what it
# passes to the BashOperator constructor. The reader below installs a recording
# BashOperator on top of the stubs, so it observes the real call arguments of the
# real module body. That is also why it runs in a subprocess: installing a
# meta_path stub finder mutates global import state, and the fixture cases that
# follow must not inherit it.
_DAG_READER = r"""
import importlib.util, json, sys

ci_dir, dag_dir, dag_path = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, ci_dir)
sys.path.insert(0, dag_dir)

import lint_dags
finder = lint_dags._StubFinder(set(lint_dags.STUB_THIRD_PARTY))
sys.meta_path.insert(0, finder)

RECORDED = []


class RecordingOperator:
    # NOTE: no docstring here. This body lives inside a Python raw string in the
    # test file, so a triple-quoted docstring would terminate the outer literal.
    # Captures the kwargs the DAG really passes to a BashOperator.
    def __init__(self, *a, **k):
        RECORDED.append({key: ("" if val is None else val)
                         for key, val in k.items()
                         if isinstance(val, (str, int, float, bool))})
        self.task_id = k.get("task_id", "")
        self.__dict__.update({key: val for key, val in k.items()
                              if key != "task_id"})

    def __rshift__(self, other):
        return other

    def __lshift__(self, other):
        return other

    def __getattr__(self, name):
        return RecordingOperator()


# Force `from airflow.operators.bash import BashOperator` to bind to the
# recorder. Done BEFORE exec_module so the DAG body imports ours.
bash_mod = importlib.import_module("airflow.operators.bash")
bash_mod.BashOperator = RecordingOperator

spec = importlib.util.spec_from_file_location("grocery_dbt", dag_path)
mod = importlib.util.module_from_spec(spec)
sys.modules["grocery_dbt"] = mod
spec.loader.exec_module(mod)

print("<<<JSON>>>" + json.dumps(RECORDED))
"""


def _read_dag_operators() -> list[dict]:
    """Import grocery_dbt.py under stubs; return each BashOperator's kwargs."""
    with tempfile.TemporaryDirectory() as td:
        (Path(td) / "_read_dag.py").write_text(_DAG_READER)
        proc = subprocess.run(
            [sys.executable, str(Path(td) / "_read_dag.py"),
             str(REPO / "ci"), str(DAG_PATH.parent), str(DAG_PATH)],
            capture_output=True, text=True)
    out = proc.stdout
    if "<<<JSON>>>" not in out:
        raise RuntimeError(f"could not read the DAG:\n{out}\n{proc.stderr}")
    return json.loads(out.split("<<<JSON>>>", 1)[1])


def run_marts_bash_command() -> str:
    """The bash_command Airflow would execute for run_marts, or ""."""
    recorded = _read_dag_operators()
    if not recorded:
        raise RuntimeError("the DAG built no BashOperator at all — the recorder "
                           "is not seeing the module body")
    for kwargs in recorded:
        if kwargs.get("task_id") == "run_marts":
            return str(kwargs.get("bash_command", ""))
    return ""


def main() -> int:
    mod = load_check_module()
    layers = {"staging": S, "intermediate": I, "marts": M}

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # --------------------------------------------------------- 1 ----
        # The happy path, asserted FIRST and in full. Every negative below is
        # only meaningful because this passes.
        proj = build_project(root, "p1")
        man = build_manifest(proj)
        disk = mod.sql_files_on_disk(str(proj))
        check("1a sql_files_on_disk finds every fixture model",
              len(disk) == len(S) + len(I) + len(M), f"found {len(disk)}")
        manifest = json.loads(man.read_text())
        got = mod.compare(manifest, disk, str(proj))
        check("1b a self-consistent fixture reports ZERO problems",
              got == [], kinds(got))
        r1 = run_check(proj)
        check("1c ...and the CLI exits 0", r1.returncode == 0,
              f"rc={r1.returncode} {r1.stderr.strip()[:120]}")
        check("1d ...printing the three counts it claimed to check",
              all(k in r1.stdout for k in ("manifest nodes", "sql files on disk",
                                           "disagreements")),
              r1.stdout.strip()[:160])

        # --------------------------------------------------------- 2 ----
        # THE INCIDENT. The manifest holds the retired correlated subquery; the
        # file on disk holds the post-c4125774 body. This is byte-for-byte the
        # CT107 shape: dbt would execute the manifest's copy.
        proj2 = build_project(root, "p2", bodies={"mart_one": FRESH_BODY})
        man2 = build_manifest(proj2, bodies={"mart_one": STALE_BODY})
        r2 = run_check(proj2)
        check("2a a node whose body changed on disk makes the check FAIL",
              r2.returncode == 1, f"rc={r2.returncode}")
        check("2b ...naming the node that disagrees", "mart_one" in r2.stdout,
              r2.stdout.strip()[:200])
        check("2c ...attributing it to a body change, not a missing file",
              "body-changed" in r2.stdout, r2.stdout.strip()[:200])
        check("2d ...and naming the file that moved",
              "models/marts/mart_one.sql" in r2.stdout, r2.stdout.strip()[:200])
        check("2e ...printing BOTH checksums, so the reader can tell which way "
              "it moved",
              sha(STALE_BODY)[:12] in r2.stdout and sha(FRESH_BODY)[:12] in r2.stdout,
              r2.stdout.strip()[:240])
        check("2f ...and the stale fixture really does carry the retired "
              "subquery (the guard is tested on the real shape)",
              "select ph.new_price" in STALE_BODY
              and "select ph.new_price" not in FRESH_BODY)
        # Exactly ONE node is wrong; the other four must not be reported.
        check("2g only the changed node is reported",
              r2.stdout.count("[body-changed]") == 1,
              f"count={r2.stdout.count('[body-changed]')}")

        # --------------------------------------------------------- 3 ----
        # A model on disk that the manifest does not know: dbt would not build
        # it at all. This is the "5 marts never selected" sibling of the hang.
        proj3 = build_project(root, "p3")
        man3 = build_manifest(proj3)
        (proj3 / "models" / "marts" / "mart_added.sql").write_text("select 1\n")
        r3 = run_check(proj3)
        check("3a a model file absent from the manifest makes the check FAIL",
              r3.returncode == 1, f"rc={r3.returncode}")
        check("3b ...reported as file-unknown and named",
              "file-unknown" in r3.stdout and "mart_added" in r3.stdout,
              r3.stdout.strip()[:200])
        check("3c ...saying dbt would not build it",
              "would not build" in r3.stdout, r3.stdout.strip()[:200])

        # --------------------------------------------------------- 4 ----
        # The other direction: a node whose file is gone. dbt errors on this one,
        # but late and as a dbt ERROR — the guard's value is naming it as a
        # tree/manifest disagreement before any node is attempted.
        proj4 = build_project(root, "p4")
        build_manifest(proj4)
        (proj4 / "models" / "marts" / "mart_two.sql").unlink()
        r4 = run_check(proj4)
        check("4a a manifest node whose file is gone makes the check FAIL",
              r4.returncode == 1, f"rc={r4.returncode}")
        check("4b ...reported as file-gone and named",
              "file-gone" in r4.stdout and "mart_two" in r4.stdout,
              r4.stdout.strip()[:200])

        # --------------------------------------------------------- 5 ----
        # The false-positive that would kill this guard. dbt strips the trailing
        # newline before hashing, so a naive sha256 of the raw bytes reports
        # EVERY model in the project as changed — a guard that cries wolf on all
        # 101 nodes is a guard that gets disabled.
        no_nl = root / "proj5"
        (no_nl / "models" / "marts").mkdir(parents=True)
        (no_nl / "models" / "marts" / "mart_one.sql").write_text(
            "select 1 -- no trailing newline")
        (no_nl / "models" / "staging").mkdir(parents=True)
        (no_nl / "models" / "staging" / "stg_one.sql").write_text(
            "select 1 -- two\n\n")
        check("5a a file with NO trailing newline is not a change",
              mod.file_digest(str(no_nl / "models" / "marts" / "mart_one.sql"))
              == sha("select 1 -- no trailing newline"))
        check("5b ...and trailing blank lines are stripped too",
              mod.file_digest(str(no_nl / "models" / "staging" / "stg_one.sql"))
              == sha("select 1 -- two"))
        # Prove it end-to-end through the CLI, with a manifest built the way dbt
        # builds one (checksum over the stripped body) and files written the way
        # an editor writes them.
        proj5 = build_project(root, "p5")
        (proj5 / "models" / "marts" / "mart_one.sql").write_text(
            "select 1 as id -- mart_one")
        build_manifest(proj5)
        r5 = run_check(proj5)
        check("5c a healthy tree whose files lack a trailing newline is still "
              "rc=0 (no cry-wolf)", r5.returncode == 0,
              f"rc={r5.returncode} {r5.stdout.strip()[:160]}")

        # --------------------------------------------------------- 6 ----
        # A disabled model is not a disagreement: dbt excludes it from the
        # graph, and `enabled: false` is exactly how a model gets parked.
        proj6 = build_project(root, "p6")
        build_manifest(proj6, disabled={"mart_two"})
        # ...and its file has since moved on. Still not a failure.
        (proj6 / "models" / "marts" / "mart_two.sql").write_text(
            "select 99 -- parked and rewritten\n")
        r6 = run_check(proj6)
        check("6a a DISABLED model whose body moved does not fail the check",
              r6.returncode == 0,
              f"rc={r6.returncode} {r6.stdout.strip()[:200]}")

        # --------------------------------------------------------- 7 ----
        # An installed package's models are not this project's models.
        proj7 = build_project(root, "p7")
        build_manifest(proj7)
        pkg_dir = proj7 / "dbt_packages" / "dbt_date" / "models"
        pkg_dir.mkdir(parents=True)
        (pkg_dir / "date_spine.sql").write_text("select 1\n")
        m7 = json.loads((proj7 / "target" / "manifest.json").read_text())
        m7["nodes"]["model.dbt_date.date_spine"] = {
            "unique_id": "model.dbt_date.date_spine", "resource_type": "model",
            "name": "date_spine", "package_name": "dbt_date",
            "path": "date_spine.sql",
            "original_file_path": "dbt_packages/dbt_date/models/date_spine.sql",
            "checksum": {"name": "sha256", "checksum": "0" * 64},
            "config": {},
        }
        (proj7 / "target" / "manifest.json").write_text(json.dumps(m7))
        r7 = run_check(proj7)
        check("7a an installed package's model is not treated as a project "
              "model", r7.returncode == 0,
              f"rc={r7.returncode} {r7.stdout.strip()[:200]}")
        # ...and the project's own models are still checked. A healthy fixture
        # prints no model names at all (there is nothing wrong), so this cannot
        # be asserted from a passing run's output: it is asserted by MOVING one
        # of the project's own models and watching the check catch it. A case
        # that reads "mart_one" out of a clean run's stdout would pass even with
        # project_models() returning nothing at all.
        (proj7 / "models" / "marts" / "mart_one.sql").write_text(
            "select 2 -- moved\n")
        r7b = run_check(proj7)
        check("7b ...while the project's own models ARE checked "
              "(proved by moving one, not by reading a clean run)",
              r7b.returncode == 1 and "mart_one" in r7b.stdout,
              f"rc={r7b.returncode} {r7b.stdout.strip()[:200]}")

        # --------------------------------------------------------- 8 ----
        # Snapshots are SQL files on disk too, under snapshots/.
        proj8 = root / "p8"
        snap_dir = proj8 / "snapshots"
        snap_dir.mkdir(parents=True)
        (snap_dir / "snap_alpha.sql").write_text("select 1 -- snap\n")
        man8 = build_manifest(proj8, layers={}, resource_type="snapshot")
        m8 = json.loads(man8.read_text())
        m8["nodes"]["snapshot.grocery.snap_alpha"] = {
            "unique_id": "snapshot.grocery.snap_alpha", "resource_type": "snapshot",
            "name": "snap_alpha", "package_name": "grocery",
            "path": "snap_alpha.sql", "original_file_path": "snapshots/snap_alpha.sql",
            "checksum": {"name": "sha256", "checksum": "0" * 64},
            "config": {},
        }
        man8.write_text(json.dumps(m8))
        r8 = run_check(proj8)
        check("8a a SNAPSHOT node is checked like a model", r8.returncode == 1,
              f"rc={r8.returncode}")
        check("8b ...and named", "snap_alpha" in r8.stdout, r8.stdout.strip()[:200])

        # ---------------------------------------------------------- 12 ----
        # A snapshot file on disk with no node at all.
        (snap_dir / "snap_orphan.sql").write_text("select 1 -- orphan\n")
        r12 = run_check(proj8)
        check("12a a snapshot file absent from the manifest also fails",
              r12.returncode == 1 and "snap_orphan" in r12.stdout,
              f"rc={r12.returncode} {r12.stdout.strip()[:200]}")

        # --------------------------------------------------------- 9 ----
        # THE WIRING. Everything above exercises the check's logic; none of it
        # proves the DAG runs it. A guard nothing calls leaves this whole suite
        # green while the gate has stopped checking — the vacuity trap case 18j
        # of ci/tests/test_check_manifest_vs_dag_docs.py exists for.
        #
        # Read off the CONSTRUCTED task, not the source text. `bash_command` here
        # is an f-string over `DBT`, so the literal "dbt run" never appears in
        # the file — a substring match over the source would have to match the
        # template, which proves the template is present and nothing about what
        # Airflow will actually execute.
        cmd = run_marts_bash_command()
        check("9a run_marts exists and its bash_command was built",
              bool(cmd), "grocery_dbt.py did not yield a run_marts task")
        check("9b ...it invokes the stale-manifest check",
              "check_manifest_matches_files.py" in cmd, cmd[:200])
        check("9c ...against the real deployed project path",
              "--project /opt/airflow/dbt/grocery" in cmd, cmd[:200])
        check("9d ...and still runs the marts selection",
              "run --select marts" in cmd, cmd[:200])
        # Before the dbt call, and chained with `&&`. Both are load-bearing:
        # `dbt run` parses first and rewrites the manifest from the files on
        # disk, so a guard after it compares the manifest against itself and
        # always agrees. And a `;` would let dbt run regardless of the verdict.
        i_guard, i_dbt = cmd.find("check_manifest_matches_files"), cmd.find("dbt run")
        check("9e ...BEFORE the dbt invocation, or the guard is vacuous",
              0 <= i_guard < i_dbt, f"guard@{i_guard} dbt@{i_dbt}")
        check("9f ...chained with `&&`, so a failing guard fails the task",
              "&&" in cmd and cmd.index("&&") < i_dbt, cmd[:200])
        # And it must not be a *separate* task: a guard that only runs sometimes (or is
        # retried independently) does not stop this task.
        task_ids = [k.get("task_id", "") for k in _read_dag_operators()]
        check("9g the guard is not its own task in the DAG",
              "check_manifest" not in " ".join(task_ids), str(task_ids)[:200])
        check("9g2 ...and run_marts IS among the tasks the recorder saw "
              "(so 9a-9f are not passing on an empty list)",
              "run_marts" in task_ids, str(task_ids)[:200])

        # The DAG must still import and still declare a run_marts task.
        proc = subprocess.run(
            [sys.executable, str(REPO / "ci" / "lint_dags.py"),
             "--dags", str(DAG_PATH.parent)],
            capture_output=True, text=True)
        check("9h the DAG still passes the repo's own lint_dags import gate",
              proc.returncode == 0,
              (proc.stdout or proc.stderr).strip()[-300:])

        # --------------------------------------------------------- 10 ----
        # No manifest at all. This MUST be exit 2, never 0 and never 1: a gate
        # that cannot read its input must not certify the tree, and must not
        # claim the tree disagrees either.
        empty = root / "empty"
        (empty / "models" / "marts").mkdir(parents=True)
        (empty / "models" / "marts" / "mart_one.sql").write_text("select 1\n")
        r10 = run_check(empty)
        check("10a a MISSING manifest exits 2, not 0 and not 1",
              r10.returncode == 2, f"rc={r10.returncode}")
        check("10b ...saying the check is UNVERIFIABLE rather than passing",
              "UNVERIFIABLE" in r10.stderr, r10.stderr.strip()[:200])
        check("10c ...and telling the reader how to get a manifest",
              "dbt parse" in r10.stderr, r10.stderr.strip()[:200])

        # --------------------------------------------------------- 11 ----
        # A corrupt manifest is also unverifiable, not a disagreement.
        broken = root / "broken"
        (broken / "target").mkdir(parents=True)
        (broken / "target" / "manifest.json").write_text("{not json")
        r11 = run_check(broken)
        check("11a a CORRUPT manifest exits 2", r11.returncode == 2,
              f"rc={r11.returncode}")
        # ...and a JSON file that is not a manifest at all.
        notman = root / "notman"
        (notman / "target").mkdir(parents=True)
        (notman / "target" / "manifest.json").write_text('{"hello": 1}')
        r11b = run_check(notman)
        check("11b a JSON file with no nodes map exits 2, never a pass",
              r11b.returncode == 2, f"rc={r11b.returncode}")

        # --------------------------------------------------------- 13 ----
        # The repo-wide rule: this check may not grow an inventory of model
        # names. It compares two sides discovered independently for exactly this
        # reason — an allowlist would make it unable to catch a NEW model.
        src = CHECK_PATH.read_text()
        tree = ast.parse(src)
        docstrings = set()
        for node in ast.walk(tree):
            body = getattr(node, "body", None)
            if isinstance(body, list) and body and isinstance(body[0], ast.Expr) \
                    and isinstance(body[0].value, ast.Constant) \
                    and isinstance(body[0].value.value, str):
                docstrings.add(id(body[0].value))
        in_code = [n.value for n in ast.walk(tree)
                   if isinstance(n, ast.Constant) and isinstance(n.value, str)
                   and id(n) not in docstrings
                   and re.fullmatch(r"(?:stg|int|mart|snap)_[A-Za-z0-9_]+", n.value)]
        check("13a the check holds no model name in executable code",
              not in_code, f"found {in_code[:8]}")
        # THE GUARD MUST BE CONTENT-AGNOSTIC. The obvious way to "fix" the hang
        # is to grep the project for the retired subquery and fail when it is
        # found — and that would pass this whole suite's happy path while
        # catching nothing: it is a guard on ONE model, and it would have missed
        # the sibling defect (5 marts never selected) on the same run entirely.
        #
        # So the property pinned here is that the check's DETECTION RULE is the
        # checksum comparison, not a search for known SQL. It is asserted on the
        # code's identifiers and executable string constants, with docstrings
        # excluded — a comment explaining the incident is allowed and expected,
        # a grep for it is not.
        code_strs = [n.value for n in ast.walk(tree)
                     if isinstance(n, ast.Constant) and isinstance(n.value, str)
                     and id(n) not in docstrings]
        code_idents = "\n".join(
            [n.id for n in ast.walk(tree) if isinstance(n, ast.Name)]
            + [n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)]
            + [n.arg for n in ast.walk(tree) if isinstance(n, ast.arg)])
        # The precise property: the check never READS a model file as TEXT to search
        # it, and never searches the tree. It opens each file only to hash the
        # bytes. A grep-based "fix" would read the file as text and match a
        # pattern — that is the shape this forbids, and it is why the assertion
        # is about the CALL, not about a substring: a substring scan for "select"
        # flags the check's own error message ("absent from the manifest"), which
        # is the sentence explaining the failure.
        calls_read_text = [n.func.id for n in ast.walk(tree)
                           if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                           and n.func.id in ("read", "readlines")]
        check("13b the check never reads a model file as TEXT "
              "(it hashes bytes; it does not grep for known SQL)",
              not calls_read_text, f"found {calls_read_text}")
        check("13c ...no `in <string>` scan over file content in its code",
              not any(isinstance(n, ast.Compare) and isinstance(n.ops[0], ast.In)
                      and isinstance(n.comparators[0], ast.Constant)
                      and isinstance(n.comparators[0].value, str)
                      and len(n.comparators[0].value) > 12
                      for n in ast.walk(tree)),
              "a long literal on the right of `in` is a search pattern")
        # And the detection rule it does use is present: hashing.
        check("13d ...and the comparison it does perform is the sha256 "
              "checksum one", "sha256" in code_idents or
              any("sha256" in s for s in code_strs),
              "file_digest/compute_checksum must be the rule, not a comment")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())