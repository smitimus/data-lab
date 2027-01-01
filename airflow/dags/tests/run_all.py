#!/usr/bin/env python3
"""
run_all.py — the one entrypoint for `airflow/dags/tests` (t_bddc7add)
=====================================================================

40 suites live in this directory. Before this file, TWO of them had a caller
(`.github/workflows/data-lab-ci.yml` runs `test_manifest_vs_docs.py
--packages-only` and `test_semantic_serve_spec.py`) and the other 38 were
documented one command at a time in `airflow/README.md`. Nothing listed them,
nothing ran them together, and `test_support_ingest_contract.py` sat in the
docstring-only state the card was filed for: pytest-style, no `__main__`, no
pytest in the image — so `python <file>` was green and asserted nothing.

    python3 airflow/dags/tests/run_all.py                    # the CI tier
    python3 airflow/dags/tests/run_all.py --list             # tier + reason
    python3 airflow/dags/tests/run_all.py --tier worker      # the slot battery
    docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --all
    python3 airflow/dags/tests/run_all.py --only test_support_ingest_contract.py
    python3 airflow/dags/tests/run_all.py --hermetic         # prove the CI tier
    run_all.py --dags-dir /tmp/candidate/dags                # judge another tree

Every suite is pointed at THIS file's tree: `DAGS_DIR`, `GIA_DAG_PATH` and the
dbt paths are exported from `__file__`, and `DAGS_DIR` is put on `PYTHONPATH`
(the DAG modules import their siblings by bare name — `from pipeline_dag import
build_dag` — and `python <dir>/tests/x.py` puts only `tests/` on the path, so
without that every dags-domain suite dies at import). Those exports OVERWRITE
whatever the environment carries: a slot's `env_file` may say
`DAGS_DIR=/opt/airflow/dags`, and inheriting that while the battery runs from a
candidate tree would have it judge one tree's code with another tree's suites.
Use `--dags-dir` / `--dbt-root` to aim it somewhere on purpose.

Every suite runs in its OWN subprocess, which is not a detail: several suites
install stand-ins into `sys.modules` (`airflow`, `psycopg2`, `requests`) to load
a DAG module without importing Airflow. In one process the first suite's stubs
would poison the next one's real import, and the verdict would depend on
alphabetical order. It also means a suite that raises at import time is one
failed row in the tally, not a dead runner.

THE TIERS, and which of them block CI
-------------------------------------
`static` — hermetic: stdlib + PyYAML, no `airflow`, no `psycopg2`, no `requests`,
           no database, no network, no docker. These are the suites a hosted CI
           runner can execute, so these BLOCK CI (`.github/workflows/
           data-lab-ci.yml`, step "dags/tests battery (blocking)").

`worker` — needs the airflow image: the `airflow` package, `psycopg2`, the dbt
           tree, `/opt/airflow/dags` layout. Hermetic in the sense that no
           warehouse is required, but not runnable on a bare runner, so it does
           NOT block GitHub CI. It is the slot battery:
           `docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py
           --all`.

`live`  — needs a live EDW / source API / Airflow metadata DB, and several write
           to a scratch schema. Run on a slot, never in CI:
           `run_all.py --tier live` (or `--all` inside the worker).

THREE `static` SUITES READ THE REPO TREE, WHICH THE WORKER DOES NOT MOUNT
------------------------------------------------------------------------
`test_manifest_vs_docs.py` reads `AGENTS.md`, `docs/` and the dbt one-liners;
`test_semantic_serve_spec.py` reads `superset/setup.py` (the seed);
`test_schedule_zone_claims.py` reads `airflow/README.md` and
`docs/RETENTION.md` (the schedule-zone docs guard). None is in
the airflow image: `airflow-worker` mounts `<repo>/airflow/dags` at
`/opt/airflow/dags` and `<repo>/airflow/dbt` at `/opt/airflow/dbt` and NOTHING
else (`airflow/compose.yaml`), so the `find_repo_root()` this file mirrors from
them finds no repo above `/opt/airflow/dags/tests`. (Five suites define that
predicate; the other two — `test_semantic_grain.py`,
`test_semantic_product_key.py` — fall back to the mounted dbt tree and run in the
worker.) Measured on dev/CT106, 2026-12-07, tree at
main 11b9dbf (t_4e9ae68c): the seed spec resolved its seed to the hardcoded
`/opt/data-lab/superset/setup.py`, failed 4 checks on a file the container does
not have, and put a permanent `FAIL` line in EVERY slot's `--all` battery — while
`test_manifest_vs_docs.py` printed `SKIP no doc claims checked`, exited 0 and
reported a green line that had verified nothing.

So a repo-tree suite is SKIPPED only where NO repo root is visible at all
(`REPO_TREE_FILES` + `find_repo_root`) — the worker-mount question — with the
reason printed and counted in `skipped`, the same treatment a tier gets when its
prerequisite is missing. Never silent: the header says whether the tree was
found, and `--only <suite>` in that environment is a FAILURE, because a suite
asked for by name and then skipped verified nothing.

Where the root IS found but a marker file is absent, the suite is a FAILURE, not a
skip: a partial checkout is a defect, not an environment. Running it there is
worse than useless — `test_manifest_vs_docs.py` prints `SKIP no doc claims
checked` and exits 0 (measured, t_4e9ae68c review), and the seed spec fails four
checks naming the file the caller just deleted — so the battery names the missing
file under the root it found and reddens instead. The same holds where
`find_repo_root()` finds nothing BECAUSE the marker was deleted (`AGENTS.md` is
part of its predicate) but a `.git` ancestor says this is a checkout: a tree that
lost its marker fails, it does not become the worker's skip. Only a directory with
neither a repo root nor a `.git` above it is the worker mount.

Running the battery from a complete checkout runs all three (they resolve their own
paths there and need no flag — a `--superset` argument could not help, the runner
derives its paths from this file and would be missing the identical tree), and CI
runs each on its own step (`OWN_CI_STEP`). Passing the suite a path the CONTAINER
cannot see is not an option, so this is the whole contract.

A tier whose prerequisite this environment lacks is SKIPPED with the reason and
counted, never silently dropped — `--all` on the host prints
`15 passed, 0 failed, 25 skipped` and says why each tier was skipped.

WHY THERE IS A REGISTRY, AND WHAT KEEPS IT HONEST
-------------------------------------------------
The card's defect class is "a guard that nothing executes". Its recurrence would
be a 35th suite that nobody classifies, so `SUITES` must match the directory in
BOTH directions: a `test_*.py` on disk that is not in `SUITES` is a FAILURE
(named), and an entry with no file is a FAILURE too. Adding a suite therefore
forces the author to say which tier it is in, and a mis-classification toward
`static` reddens CI where the prerequisites are genuinely absent.

Two more rules the runner enforces on every suite, because both are this card's
near neighbours:

* **rc=0 with no output is a FAILURE.** A suite that prints nothing has reported
  no check, and "green and silent" is exactly how this file's subject passed for
  months. If a suite is legitimately quiet it can print one line — but it has to
  say something.
* **A skipped suite is printed with its reason and counted.** `--all` never
  reports a tier as green that it did not run.

Exit status: 0 only when every selected suite ran and passed. 1 on any failed or
unclassified suite. Skipped tiers do not fail the run (they are reported), but a
skipped suite the caller asked for by name (`--only`) is a failure, because a
`--only X` that skips X is another green line that verified nothing.
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DAGS_DIR = HERE.parent                      # /opt/airflow/dags, or <repo>/airflow/dags
DBT_ROOT = DAGS_DIR.parent / "dbt"          # /opt/airflow/dbt,  or <repo>/airflow/dbt

TIERS = ("static", "worker", "live")


def find_repo_root(start):
    """The checkout root above `start`, or None.

    The SAME predicate the three repo-tree suites use (`AGENTS.md` +
    `airflow/dbt/grocery`), because the battery must decide whether a suite CAN
    run with exactly the question the suite asks itself — a different test here
    would either skip a suite that would have run, or run one that cannot.
    `airflow-worker` mounts `<repo>/airflow/dags` at `/opt/airflow/dags` and
    `<repo>/airflow/dbt` at `/opt/airflow/dbt` and nothing else, so from
    `/opt/airflow/dags/tests` this walks past `/opt` and finds nothing.
    """
    d = start
    for _ in range(6):
        if (d / "AGENTS.md").is_file() and (d / "airflow" / "dbt" / "grocery").is_dir():
            return d
        if d.parent == d:
            break
        d = d.parent
    return None


def find_checkout_root(start):
    """The nearest ancestor carrying a `.git` (a directory, or the file a git
    worktree uses), or None.

    This is NOT `find_repo_root()` widened — it decides nothing about where a
    suite may read from. It only answers "is this environment a checkout at
    all?", which is what separates a partial checkout (a defect) from the worker's
    unmounted tree (an environment). `airflow-worker` has no `.git` anywhere
    above `/opt/airflow/dags/tests` (measured, dev/CT106).
    """
    d = start
    for _ in range(6):
        if (d / ".git").exists():
            return d
        if d.parent == d:
            break
        d = d.parent
    return None


REPO_ROOT = find_repo_root(HERE)
CHECKOUT_ROOT = find_checkout_root(HERE)

# Suites whose input is the REPO TREE — outside the two directories the worker
# mounts — with the files that must exist under the repo root for them to work.
# See "THREE `static` SUITES READ THE REPO TREE" in the module docstring: measured
# on dev/CT106 (t_4e9ae68c), running them where the tree is absent gave one
# permanent red line (4 failed checks on /opt/data-lab/superset/setup.py, which
# the container does not have) and one vacuous green (`SKIP no doc claims
# checked`, exit 0). They run from a complete checkout and on CI's own steps;
# where no repo root is visible the battery skips them WITH the reason, `--only`
# on one is a failure, and a root that IS visible but lacks a marker file is a
# FAILURE (a partial checkout is a defect, and the suites cannot judge it).
REPO_TREE_FILES = {
    "test_manifest_vs_docs.py": ("AGENTS.md",),
    "test_schedule_zone_claims.py": ("airflow/README.md", "docs/RETENTION.md"),
    "test_semantic_serve_spec.py": ("superset/setup.py",),
}


def repo_tree_problem(name):
    """`(action, reason)` for a repo-tree suite.

    * `(None, None)` — it can run here.
    * `("skip", reason)` — NO repo root and no `.git` ancestor either: the worker
      mount (`airflow-worker` mounts only dags/ and dbt/). The suite is skipped
      with the reason printed and counted.
    * `("fail", reason)` — this IS a checkout (a `.git` ancestor) but the marker
      file is absent, with or without `find_repo_root()`. A partial checkout is a
      defect, not an environment: the suite is a FAILURE with the missing file
      named. It is not run either, because in a tree whose `AGENTS.md` is gone
      `test_manifest_vs_docs.py` reports "no doc claims checked" and exits 0 — a
      green line over nothing. Note `AGENTS.md` is part of `find_repo_root()`'s
      predicate, so deleting it removes the root itself; the `.git` check is what
      keeps that input from turning into a skip.

    Not a widening of `find_repo_root()` to guess a path — either the marker
    files are under a root this file can see, or the suite is skipped/failed. A
    `--superset` argument pointing into the repo would not help: the runner
    resolves paths from this file, exactly as the suite does, so inside the
    worker it is missing the identical tree.
    """
    files = REPO_TREE_FILES.get(name)
    if not files:
        return None, None
    if REPO_ROOT is None and CHECKOUT_ROOT is None:
        action = "skip"
        missing = list(files)
        where = (f"no repo root above {HERE}; airflow-worker mounts only "
                 f"dags/ and dbt/")
    elif REPO_ROOT is None:
        action = "fail"
        missing = list(files)
        where = (f"a git checkout at {CHECKOUT_ROOT} with no repo root this file "
                 f"recognises above {HERE} — a partial checkout is a defect, not "
                 f"an environment")
    else:
        missing = [f for f in files if not (REPO_ROOT / f).is_file()]
        if not missing:
            return None, None
        action = "fail"
        where = (f"missing under the repo root at {REPO_ROOT} — a partial "
                 f"checkout is a defect, not an environment")
    hint = ""
    if name in OWN_CI_STEP:
        hint = (f" — run it from a checkout: {OWN_CI_STEP[name]}"
                if action == "skip"
                else f" — restore the file (CI: {OWN_CI_STEP[name]})")
    return action, f"needs {', '.join(missing)} from the repo tree ({where}){hint}"


# name -> (tier, why the tier). The reason is shown by --list and printed on a
# skip, so it has to say what the suite actually needs.
SUITES = {
    # ------------------------------------------------------------------ static
    "test_dag_registry_guard.py": (
        "static",
        "reads tools/check_dag_registry.py and a git index only — no Airflow, no DB"),
    "test_dbt_build_concurrency.py": (
        "static",
        "reads the dbt project on disk + yaml — no dbt, no DB"),
    "test_dbt_test_coverage.py": (
        "static",
        "reads the committed column inventories + coverage/exemptions.json + dbt "
        "YAML/tests — no dbt, no DB"),
    "test_exec_report_export.py": (
        "static",
        "unittest cases over the exporter with its Superset/EDW clients stubbed"),
    "test_manifest_vs_docs.py": (
        "static",
        "docs one-liners vs the model files / manifest — no DB, no network"),
    "test_retention_registry.py": (
        "static",
        "the retention registry and its refusal logic — no DB (the live half is "
        "test_retention_guard_live.py)"),
    "test_schedule_zone_claims.py": (
        "static",
        "reads airflow/dags + tools source, airflow/README.md and docs/RETENTION.md "
        "text only — no Airflow, no DB"),
    "test_semantic_grain.py": (
        "static",
        "the MetricFlow YAMLs only — --verify-uniqueness is the warehouse half"),
    "test_semantic_product_key.py": (
        "static",
        "the semantic YAMLs only — no warehouse"),
    "test_semantic_serve_spec.py": (
        "static",
        "the serve spec vs the semantic YAMLs and the DAG source — no warehouse"),
    "test_source_window_contract.py": (
        "static",
        "the refusal logic; the published-contract read skips without a source DB "
        "(full-cycle sets REQUIRE_SOURCE_CONTRACT=1 to make that skip a failure)"),
    "test_support_ingest_contract.py": (
        "static",
        "execs support_ingest_api with airflow/psycopg2/requests stubbed"),
    "test_support_ingest_transition.py": (
        "static",
        "execs support_ingest_api with airflow/psycopg2 stubbed"),
    "test_support_keyset_pager.py": (
        "static",
        "execs support_ingest_api with airflow/psycopg2 stubbed and drives "
        "_Pager against a scripted ticket route — no Airflow, no DB, no network"),
    "test_verisim_support_readiness.py": (
        "static",
        "the support readiness gate's verdict logic; requests inserted as a "
        "stand-in, no Airflow, no DB"),
    # ------------------------------------------------------------------ worker
    "test_absent_routes.py": (
        "worker", "imports grocery_ingest_api under real Airflow; no EDW reach"),
    "test_backfill_conf.py": (
        "worker", "runs in airflow-dag-processor — needs the real Airflow ORM"),
    "test_capped_routes.py": (
        "worker", "imports grocery_ingest_api under real Airflow; no EDW reach"),
    "test_dbt_grocery_test_order.py": (
        "worker", "imports grocery_dbt.py under real Airflow + the dbt project"),
    "test_dbt_inventory.py": (
        "worker", "imports grocery_dbt.py under real Airflow + the dbt project"),
    "test_dbt_layer_test_order.py": (
        "worker", "imports support_dbt.py under real Airflow + the dbt project"),
    "test_dbt_staging_order.py": (
        "worker", "imports grocery_dbt.py under real Airflow + the dbt project"),
    "test_freshness_history.py": (
        "worker", "imports the freshness DAG under real Airflow"),
    "test_ingest_retention_floor.py": (
        "worker", "imports the real DAG module; the suite itself refuses on a host "
        "without the airflow image"),
    "test_layer_verdict.py": (
        "worker", "its blocked-ORM case re-runs itself in a child that needs real "
        "Airflow to apply block_orm_access()"),
    "test_load_order.py": (
        "worker", "imports grocery_ingest_api under real Airflow + the staging yml"),
    "test_ops_volume.py": (
        "worker", "imports the volume-recorder DAG under real Airflow"),
    "test_pipeline_alerts.py": (
        "worker", "runs in airflow-dag-processor — needs the real Airflow ORM"),
    "test_pipeline_prune_before_dbt.py": (
        "worker", "imports grocery_complete_pipeline under real Airflow; no DB"),
    "test_profile_env_var.py": (
        "worker", "needs psycopg2 present for the credential-refusal cases to mean "
        "what they say (its own find_spec precondition)"),
    "test_schema_drift.py": (
        "worker", "imports grocery_ingest_api under real Airflow + psycopg2"),
    "test_support_complete_pipeline.py": (
        "worker", "imports support_complete_pipeline under real Airflow; reads the "
        "two child DAG sources + renders the backfill template"),
    "test_support_load_order.py": (
        "worker", "imports support_ingest_api under real Airflow + the staging yml"),
    "test_verisim_readiness.py": (
        "worker", "imports verisim_readiness under real Airflow; its last case "
        "probes the live source but only asserts a verdict came back"),
    "test_window_partition.py": (
        "worker", "imports grocery_ingest_api under real Airflow"),
    # -------------------------------------------------------------------- live
    "test_incremental_watermarks.py": (
        "live", "the union of both source clocks is read from the source API and "
        "source DB"),
    "test_ingest_serialization.py": (
        "live", "takes advisory locks on the live EDW to prove two loaders cannot"),
    "test_metadata_version_retention.py": (
        "live", "its last case prunes the live Airflow metadata DB"),
    "test_retention_guard_live.py": (
        "live", "writes and deletes real rows in a scratch EDW schema"),
    "test_verify_raw_vs_source.py": (
        "live", "three cases are END-TO-END against the live source"),
}

# Paths a suite reads from the environment but defaults to the /opt/airflow
# layout. `{dags}` and `{dbt}` are resolved from THIS file's location, so the
# same registry works in airflow-worker and in a checkout. Anything already set
# in os.environ wins — a caller pointing a suite at a probe tree keeps control.
ENV_TEMPLATES = {
    "test_dbt_build_concurrency.py": {"DBT_PROJECT": "{dbt}/grocery"},
    "test_dbt_test_coverage.py": {"DBT_ROOT": "{dbt}"},
    "test_dbt_inventory.py": {"DBT_PROJECT": "{dbt}/grocery"},
    "test_dbt_grocery_test_order.py": {"DBT_PROJECT": "{dbt}/grocery"},
    "test_dbt_layer_test_order.py": {"DBT_PROJECT": "{dbt}/support"},
    "test_dbt_staging_order.py": {"DBT_PROJECT": "{dbt}/grocery"},
    "test_load_order.py": {
        "STAGING_YML": "{dbt}/grocery/models/staging/staging.yml",
        "SINGULAR_TESTS_DIR": "{dbt}/grocery/tests",
    },
    "test_support_load_order.py": {
        "STAGING_YML": "{dbt}/support/models/staging/staging.yml",
    },
}

# The two suites CI runs on its OWN steps, from a checkout, with the commands
# below. They are NOT skipped by default everywhere: a complete checkout runs
# them (see REPO_TREE_FILES). Where no repo root is visible they are skipped with
# the reason, where the root is visible but their file is missing they FAIL, and
# this command is what those lines point at. CI passes --skip for both so nothing
# runs twice with different arguments.
OWN_CI_STEP = {
    "test_manifest_vs_docs.py":
        "python airflow/dags/tests/test_manifest_vs_docs.py --packages-only",
    "test_semantic_serve_spec.py":
        "python airflow/dags/tests/test_semantic_serve_spec.py",
}

# `N passed, M failed` — the tally nine of the suites print, and the one the
# newer ones print. Both are the same shape; a suite that prints a different
# tally still counts as a suite, it just contributes no check count.
TALLY_RE = re.compile(r"(\d+)\s+passed,\s*(\d+)\s+failed")
# Two more conventions this directory already uses: `All 60 … checks passed.`
# (full-cycle.sh greps the same shape) and `unittest`'s `Ran 21 tests … OK`.
ALL_PASSED_RE = re.compile(r"All (\d+)[^\n]*checks? passed")
UNITTEST_RE = re.compile(r"Ran (\d+) tests? in")

TIER_NEEDS = {
    "static": None,
    "worker": ("airflow",
               "needs the airflow image (airflow package + psycopg2) — run it inside\n"
               "airflow-worker:\n"
               "    docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --all"),
    "live": ("psycopg2",
             "needs a live EDW (psycopg2) — run it on a slot:\n"
             "    docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --tier live"),
}

# Names a hermetic run must not be able to import. See --hermetic.
BLOCKED = ("airflow", "psycopg2", "requests", "boto3")


def child_env(name, base=None):
    """The environment one suite runs under.

    Two things are set for EVERY child, and neither is optional:

    * `DAGS_DIR` / `GIA_DAG_PATH` / `DATALAB_ROOT`, derived from this file's
      location. Half the suites default them to `/opt/airflow/dags` — correct in
      the worker, wrong in a checkout, and the difference between `13 passed` and
      a `FileNotFoundError` that reads like a broken suite. They are OVERWRITTEN,
      not defaulted: a slot's `env_file` can carry `DAGS_DIR=/opt/airflow/dags`,
      and inheriting that while the battery runs from a candidate tree would have
      it judge one tree's code with another tree's suites — green, and about
      something nobody asked. Pass `--dags-dir` to aim it somewhere on purpose.
    * `PYTHONPATH` starts with `DAGS_DIR`. A dags-domain suite execs the DAG
      module, which imports its siblings by bare name (`from pipeline_dag import
      build_dag`); `python <dir>/tests/x.py` puts only `tests/` on the path, so
      without this every such suite dies with `ModuleNotFoundError: No module
      named 'pipeline_dag'` before asserting anything (measured on CT106,
      t_e2095aa8 — the reason full-cycle.sh passes `-e PYTHONPATH=/opt/airflow/
      dags` to its worker invocations).
    """
    env = dict(os.environ if base is None else base)
    env["DAGS_DIR"] = str(DAGS_DIR)
    env["GIA_DAG_PATH"] = str(DAGS_DIR / "grocery_ingest_api.py")
    env["DATALAB_ROOT"] = str(DAGS_DIR.parent)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(DAGS_DIR)] + [p for p in [env.get("PYTHONPATH")] if p])
    for key, value in ENV_TEMPLATES.get(name, {}).items():
        env[key] = value.format(dags=DAGS_DIR, dbt=DBT_ROOT)
    return env


def can_import(module):
    """True only if a child can actually IMPORT the module.

    Not `importlib.util.find_spec`: that finds a module without executing it, so
    a blocker file on PYTHONPATH answers True and a suite whose whole premise is
    "psycopg2 is importable" passes for the wrong reason (t_c35090b5).

    The probe runs with a neutral cwd: from the repo root, `import airflow`
    resolves to the repo's own top-level `airflow/` directory as a namespace
    package and reports the package as present on a box that has none.
    """
    try:
        return subprocess.run(
            [sys.executable, "-c", f"import {module}"],
            capture_output=True, timeout=120, env=dict(os.environ),
            cwd=tempfile.gettempdir(),
        ).returncode == 0
    except (subprocess.SubprocessError, OSError):
        return False


def hermetic_env(tmpdir):
    """A PYTHONPATH on which `airflow`, `psycopg2`, `requests` and `boto3` raise.

    Used by --hermetic to prove the `static` tier is what it says: a suite that
    needs one of them fails here, on a box where they happen to be installed, and
    therefore cannot be in the CI tier by accident. The stand-ins raise
    ImportError on import; a suite that installs its own stand-in into
    `sys.modules` first is unaffected, which is the point.
    """
    for module in BLOCKED:
        (Path(tmpdir) / f"{module}.py").write_text(
            f'raise ImportError("{module} is not available in the static tier '
            f'(run_all.py --hermetic)")\n'
        )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [tmpdir] + [p for p in [env.get("PYTHONPATH")] if p])
    return env


def run_one(name, env, timeout):
    started = time.time()
    try:
        proc = subprocess.run(
            [sys.executable, str(HERE / name)],
            capture_output=True, text=True, timeout=timeout, env=env,
        )
    except subprocess.TimeoutExpired:
        return None, "", f"timed out after {timeout}s"
    elapsed = time.time() - started
    output = (proc.stdout or "") + (proc.stderr or "")
    if proc.returncode == 0 and not output.strip():
        # The card's defect, generalised: exit 0 and nothing said.
        return None, output, (
            "exited 0 WITHOUT PRINTING ANYTHING — a suite that reports no check "
            "is not a passing suite (t_bddc7add)")
    outcome = "PASS" if proc.returncode == 0 else f"FAIL rc={proc.returncode}"
    return (outcome, elapsed), output, (None if proc.returncode == 0
                                        else f"exit {proc.returncode}")


def tally(output):
    """(passed, failed) from the suite's own tally, or None."""
    output = output or ""
    matches = TALLY_RE.findall(output)
    if matches:
        passed, failed = matches[-1]
        return int(passed), int(failed)
    match = ALL_PASSED_RE.search(output)
    if match:
        return int(match.group(1)), 0
    match = UNITTEST_RE.search(output)
    if match and re.search(r"^OK$", output, re.M):
        return int(match.group(1)), 0
    return None


def tail(output, lines=25):
    body = [ln for ln in (output or "").splitlines() if ln.strip()]
    return "\n".join("      " + ln for ln in body[-lines:])


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run the airflow/dags/tests suites (see the module docstring).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="tiers: static (CI), worker (slot, --all), live (slot, --tier live)",
    )
    parser.add_argument("--tier", action="append", choices=TIERS, default=None,
                        help="run this tier (repeatable; default: static)")
    parser.add_argument("--all", action="store_true",
                        help="run every tier whose prerequisite is present")
    parser.add_argument("--only", action="append", metavar="SUITE", default=[],
                        help="run just these suites (repeatable), whatever their tier")
    parser.add_argument("--skip", action="append", metavar="SUITE", default=[],
                        help="deliberately not run here (repeatable); still counted")
    parser.add_argument("--hermetic", action="store_true",
                        help="run the static tier with airflow/psycopg2/requests/"
                             "boto3 unimportable — the proof that it is the CI tier")
    parser.add_argument("--list", action="store_true", dest="list_only",
                        help="print the registry (tier + why) and exit")
    parser.add_argument("--timeout", type=int, default=600,
                        help="per-suite timeout in seconds (default 600)")
    parser.add_argument("--dags-dir", metavar="PATH", default=None,
                        help="judge this dags tree instead of the one this file "
                             "lives in (exported as DAGS_DIR, and put on PYTHONPATH)")
    parser.add_argument("--dbt-root", metavar="PATH", default=None,
                        help="the airflow/dbt tree to point the dbt-path suites at "
                             "(default: the sibling 'dbt' of the dags tree)")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="stream each suite's output instead of a summary line")
    args = parser.parse_args(argv)

    global DAGS_DIR, DBT_ROOT
    if args.dags_dir:
        DAGS_DIR = Path(args.dags_dir).resolve()
        DBT_ROOT = DAGS_DIR.parent / "dbt"
    if args.dbt_root:
        DBT_ROOT = Path(args.dbt_root).resolve()

    on_disk = {p.name for p in HERE.glob("test_*.py")}
    unclassified = sorted(on_disk - set(SUITES))
    phantom = sorted(set(SUITES) - on_disk)
    known = sorted(on_disk - set(unclassified))

    if args.list_only:
        repo_marks = {}
        for name in REPO_TREE_FILES:
            action, _reason = repo_tree_problem(name)
            if not action:
                repo_marks[name] = ""
            elif action == "skip":
                repo_marks[name] = "   [SKIPPED HERE: no repo tree]"
            else:
                repo_marks[name] = "   [FAILS HERE: repo tree has no " + \
                                   f"{'/'.join(REPO_TREE_FILES[name])}]"
        for name in sorted(SUITES):
            tier, why = SUITES[name]
            mark = "" if name in on_disk else "   [MISSING ON DISK]"
            print(f"{tier:6s} {name:38s} {why}{mark}{repo_marks.get(name, '')}")
        print(f"\n{len(SUITES)} registered, {len(on_disk)} on disk, "
              f"{len(unclassified)} unclassified, {len(phantom)} missing")
        print("repo tree: " + (
            str(REPO_ROOT) if REPO_ROOT else
            f"NONE above {HERE} but a git checkout at {CHECKOUT_ROOT} — repo-tree "
            f"suites FAIL"
            if CHECKOUT_ROOT else
            f"NONE above {HERE} — repo-tree suites are skipped"))
        if unclassified:
            print(f"UNCLASSIFIED (nothing would run them): {unclassified}")
        if phantom:
            print(f"MISSING ON DISK (the registry lies about what exists): {phantom}")
        return 0 if not (unclassified or phantom) else 1

    # Ask for a tier only if this environment can run it.
    if args.only:
        selected = {name if name.endswith(".py") else name + ".py"
                    for name in args.only}
        unknown = sorted(selected - on_disk)
        if unknown:
            print(f"not a suite in {HERE}: {unknown}")
            return 1
    elif args.all:
        selected = set(known)
    else:
        tiers = tuple(args.tier) if args.tier else ("static",)
        selected = {n for n in known if SUITES[n][0] in tiers}

    skipped = set(args.skip)
    explicit = {n if n.endswith(".py") else n + ".py" for n in args.only}
    for name in sorted(skipped & selected):
        selected.discard(name)

    # A suite whose input is the REPO TREE follows `repo_tree_problem`: where NO
    # repo root is visible it is skipped with the reason printed and counted, and
    # --only on it is still a failure (asked for by name and then skipped
    # verified nothing). Where the root IS found but the marker file is absent it
    # is a FAILURE — a partial checkout is a defect, not an environment — and it
    # is NOT run: in a tree missing `AGENTS.md` the docs suite reports "no doc
    # claims checked" and exits 0, a green line over nothing.
    auto_skips, auto_fails = {}, {}
    for name in sorted(selected):
        action, reason = repo_tree_problem(name)
        if action == "skip":
            auto_skips[name] = reason
        elif action == "fail":
            auto_fails[name] = reason
    selected -= set(auto_skips) | set(auto_fails)
    skipped |= set(auto_skips)

    env = dict(os.environ)
    blocker_dir = None
    if args.hermetic:
        blocker_dir = tempfile.mkdtemp(prefix="run_all_hermetic_")
        env = hermetic_env(blocker_dir)

    def skip_reason(name):
        return auto_skips.get(name) or OWN_CI_STEP.get(name, "skipped by --skip")

    print(f"dags/tests battery — {HERE}")
    print(f"airflow package: {'yes' if can_import('airflow') else 'no'} | "
          f"psycopg2: {'yes' if can_import('psycopg2') else 'no'}"
          + (" | HERMETIC (airflow/psycopg2/requests/boto3 blocked)" if args.hermetic else ""))
    print("repo tree: " + (
        str(REPO_ROOT) if REPO_ROOT else
        f"NONE above {HERE} but a git checkout at {CHECKOUT_ROOT} — repo-tree "
        f"suites FAIL"
        if CHECKOUT_ROOT else
        f"NONE above {HERE} — repo-tree suites are skipped"))
    print()

    failures, skipped_rows = [], []
    suites_passed = suites_failed = 0
    checks_passed = checks_failed = 0
    counted = 0

    tiers_in_play = sorted({SUITES[n][0] for n in selected}
                           | {SUITES[n][0] for n in skipped}
                           | {SUITES[n][0] for n in auto_fails})
    for tier in TIERS:
        if tier not in tiers_in_play:
            continue
        need = TIER_NEEDS[tier]
        unavailable = None
        if need is not None:
            if args.hermetic:
                unavailable = ("hermetic run — only the static tier is meaningful "
                               "(airflow/psycopg2/requests/boto3 are blocked)")
            else:
                module, reason = need
                if not can_import(module):
                    unavailable = reason
        rows = sorted(n for n in selected if SUITES[n][0] == tier)
        skips = sorted(n for n in skipped if SUITES[n][0] == tier)
        fails_here = sorted(n for n in auto_fails if SUITES[n][0] == tier)
        if not rows and not skips and not fails_here:
            continue
        print(f"── {tier} tier " + "─" * max(0, 60 - len(tier)))
        # A visible repo root that lacks the file a suite exists to check is a
        # defect of the tree: a FAILURE, printed before (and regardless of) any
        # tier-prerequisite skip, and never converted into a green skip.
        for name in fails_here:
            print(f"  FAIL  {name:38s} {auto_fails[name]}")
            suites_failed += 1
            failures.append((name, auto_fails[name], ""))
        if unavailable:
            for name in rows:
                print(f"  SKIP  {name:38s} {unavailable.splitlines()[0]}")
                skipped_rows.append((name, unavailable))
                if name in explicit:
                    failures.append((name, unavailable, ""))
            for name in skips:
                print(f"  SKIP  {name:38s} {skip_reason(name)}")
                skipped_rows.append((name, skip_reason(name)))
                if name in explicit:
                    failures.append((name, "asked for by name and then skipped: "
                                     + skip_reason(name), ""))
            continue
        for name in skips:
            print(f"  SKIP  {name:38s} {skip_reason(name)}")
            skipped_rows.append((name, skip_reason(name)))
            if name in explicit:
                failures.append((name, "asked for by name and then skipped: "
                                 + skip_reason(name), ""))
        for name in rows:
            result, output, problem = run_one(name, child_env(name, env), args.timeout)
            if args.verbose and output.strip():
                print(tail(output, lines=10_000))
            if result is None:
                suites_failed += 1
                failures.append((name, problem, output))
                print(f"  FAIL  {name:38s} {problem}")
                continue
            outcome, elapsed = result
            counts = tally(output)
            detail = ""
            if counts:
                counted += 1
                checks_passed += counts[0]
                checks_failed += counts[1]
                detail = f"{counts[0]} passed, {counts[1]} failed"
            if outcome == "PASS":
                suites_passed += 1
                print(f"  PASS  {name:38s} {detail:22s} {elapsed:.1f}s")
            else:
                suites_failed += 1
                failures.append((name, problem, output))
                print(f"  FAIL  {name:38s} {detail:22s} {elapsed:.1f}s  ({outcome})")
        print()

    for name, reason, output in failures:
        print(f"FAILED {name} — {reason}")
        if output:
            print(tail(output))
    if unclassified or phantom:
        print()
    if unclassified:
        print(f"UNCLASSIFIED suites — not in run_all.py's registry, so nothing would "
              f"run them: {unclassified}")
        print("  Add each one to SUITES with the tier it can run in (see the module "
              "docstring). A suite outside the battery is the defect this file exists "
              "to end.")
    if phantom:
        print(f"REGISTRY names suites that are not on disk: {phantom}")
        print("  Delete the entry, or restore the file — a registry that lies about "
              "what exists cannot vouch for what runs.")

    print(f"\nTOTAL: {suites_passed} passed, {suites_failed} failed, "
          f"{len(skipped_rows)} skipped")
    if counted:
        print(f"checks: {checks_passed} passed, {checks_failed} failed "
              f"(from {counted} suite(s) that print a tally)")
    if blocker_dir:
        shutil.rmtree(blocker_dir, ignore_errors=True)
    if failures or unclassified or phantom:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
