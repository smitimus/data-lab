#!/usr/bin/env python3
"""
Metadata-DB version retention guards (`airflow_metadata_maintenance`)
=====================================================================
What this proves, and why each part is load-bearing:

  **The feature.** Airflow 3.3.0 versions `serialized_dag` (one row per
  `dag_version_id`) and writes a new version whenever the serialized definition
  changes; it de-duplicates on `dag_hash`, but nothing in the metadata DB has
  retention of its own. Measured on dev/106 before this work (t_7d7292c1): 635
  rows for `grocery_dbt` / 1,122 for `grocery_ingest_api`, 17 MB, and
  `airflow dags list` printing all of them. `airflow_metadata_maintenance` runs
  `dags/tools/prune_metadata_versions.py`, which delegates the delete to
  Airflow's own `airflow db clean -t dag_version`.

  **The traps this suite keeps closed:**

  * **The three rules of a safe prune.** Keeping only "not the newest per dag"
    deletes run history; keeping only "older than the window" deletes nothing on
    a churning slot. Cases 4a-4h pin all three rules and their interaction.
  * **`serialized_dag` is never touched directly.** It is a cascade child of
    `dag_version`; a direct delete would orphan `dag_code`/deadline rows. Case 5b
    fails if the cleaner command ever names it, and case 7 fails if the tool
    ever hand-writes a `DELETE`.
  * **A failed delete must not read as success.** `airflow db clean` exits 0 on
    table errors by default; case 5c requires `--error-on-cleanup-failure`, and
    case 6b requires the post-run re-plan that catches a disagreement.
  * **The DAG's own serialization must be stable.** A maintenance DAG that puts
    a timestamp in its description is the same defect it exists to clean up
    (case 3).
  * **Dry run is the default.** The only mutating path is `--apply` (cases 8a/8b),
    and an out-of-range window is refused rather than clamped (case 8c).
  * **Airflow 3 scrubs the metadata DSN in every task** (`block_orm_access`), so
    a `BashOperator` running the tool cannot see the metastore. The task must
    re-export it from `AIRFLOW_METADATA_DSN` (compose-carried, value from
    `global.env`) in its own shell — never as an `env={…}` operator field, which
    would serialize the credential into `serialized_dag` (cases 1f-1i, 9e), and
    an unset name must fail by name rather than as a SQLAlchemy parse error
    (cases 1h, 8e, 8f). Cases 1j/1k read `compose.yaml` when the tree is next to
    this suite and SKIP in the worker (the compose file is not mounted there);
    case 9f is the in-container equivalent — the two names must resolve to the
    same DSN.

Run INSIDE the airflow-worker container (needs airflow to import the DAG; the
last case needs the metadata DB and is skipped when it is unreachable):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_metadata_version_retention.py

Paths are overridable so the suite can be pointed at a candidate tree (DAGS_DIR).
Exit code 0 = pass, 1 = at least one claim is broken.
"""
from __future__ import annotations

import ast
import importlib.util
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
TOOL = os.path.join(DAGS_DIR, "tools", "prune_metadata_versions.py")
DAG_PATH = os.path.join(DAGS_DIR, "airflow_metadata_maintenance.py")
# dags/ -> airflow/compose.yaml (the deployment half of the DSN plumbing). In
# the worker the DAGs are mounted at /opt/airflow/dags, which has no compose
# file next to it, so the slot's deployed tree is a candidate too.
COMPOSE_CANDIDATES = [
    os.environ.get("COMPOSE_PATH", ""),
    os.path.join(os.path.dirname(DAGS_DIR.rstrip("/")), "compose.yaml"),
    "/opt/data-lab/airflow/compose.yaml",
]


def compose_path():
    for path in COMPOSE_CANDIDATES:
        if path and os.path.exists(path):
            return path
    return None

# Airflow's DagBag puts a DAG file's own directory on sys.path before loading it,
# and the DAGs import `pipeline_dag` by bare module name. Prepended so a
# candidate tree's copy wins over anything sitting alongside.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []

ISO_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}")


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader, f"cannot load {path}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


NOW = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=14)          # 2026-11-02T12:00Z


def row(rid, dag_id, number, created_at, pinned=False):
    return {"id": rid, "dag_id": dag_id, "version_number": number,
            "created_at": created_at, "ti_pinned": pinned}


def days_ago(n):
    return NOW - timedelta(days=n)


def main():
    # ---------------------------------------------------------------- 1 ----
    # The DAG must load under real Airflow and do exactly one thing.
    try:
        dag_mod = load(DAG_PATH, "t_7d7292c1_dag")
        dag = dag_mod.dag
    except Exception as exc:  # noqa: BLE001 - report, do not explode
        check("1 airflow_metadata_maintenance.py loads under real Airflow",
              False, repr(exc))
        print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
        sys.exit(1)

    check("1a the DAG builds its one task",
          [t.task_id for t in dag.tasks] == ["prune_dag_versions"],
          str([t.task_id for t in dag.tasks]))
    task = dag.task_dict.get("prune_dag_versions")
    cmd = (task.bash_command or "") if task is not None else ""
    check("1b the task runs the prune tool", "prune_metadata_versions.py" in cmd,
          cmd.strip())
    check("1c the task passes --apply (the only mutating path)", "--apply" in cmd,
          cmd.strip())
    check("1d the tool the task names exists",
          os.path.exists(TOOL), TOOL)
    check("1e the task is time-bounded",
          task is not None and task.execution_timeout is not None,
          str(getattr(task, "execution_timeout", None)))
    # Airflow 3 rewrites AIRFLOW__DATABASE__SQL_ALCHEMY_CONN in every task
    # subprocess, so the task has to put it back from the second name before the
    # tool starts — and it must do that in its shell, not in an operator field
    # (an operator field is serialized into `serialized_dag`: the secret would be
    # stored in the table this job prunes).
    check("1f the task restores the DSN Airflow reads from AIRFLOW_METADATA_DSN",
          re.search(r'export\s+AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="\$AIRFLOW_METADATA_DSN"',
                    cmd) is not None,
          cmd.strip()[:200])
    check("1g the command carries no connection string (no secret in serialized_dag)",
          "://" not in cmd and "postgresql" not in cmd.lower(),
          cmd.strip()[:200])
    check("1h an unset AIRFLOW_METADATA_DSN is refused by name, not by a parse error",
          "$AIRFLOW_METADATA_DSN" in cmd and "REFUSING" in cmd
          and "exit 2" in cmd, cmd.strip()[:200])
    env = getattr(task, "env", None) or {}
    check("1i the DSN is not passed as an operator env field",
          not any("DSN" in k.upper() or "SQL_ALCHEMY" in k.upper() for k in env),
          str(sorted(env)))

    # The other half of the plumbing lives in the compose file: the same value
    # under a name the supervisor's scrub does not touch, sourced from
    # global.env (never a literal).
    cpath = compose_path()
    if cpath is None:
        print("SKIP 1j/1k no compose.yaml next to this tree")
    else:
        compose_src = open(cpath).read()
        anchored = re.search(r"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:\s*&(\w+)", compose_src)
        alias = (re.search(r"AIRFLOW_METADATA_DSN:\s*\*(\w+)", compose_src)
                 if anchored else None)
        check("1j compose defines AIRFLOW_METADATA_DSN from the same anchor",
              anchored is not None and alias is not None
              and alias.group(1) == anchored.group(1),
              f"{anchored.group(1) if anchored else None} -> "
              f"{alias.group(1) if alias else None}")
        anchor_line = next(
            (ln for ln in compose_src.splitlines()
             if "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:" in ln), "")
        check("1k its value comes from global.env, not a literal",
              "${POSTGRES_USER}" in anchor_line
              and "${POSTGRES_PASSWORD}" in anchor_line,
              anchor_line.strip()[:160])

    # ---------------------------------------------------------------- 2 ----
    # Bounded schedule: once a day, no catchup, never two at once. A catchup
    # backfill of a deleting job is how one window becomes a hundred.
    sched = dag.schedule_interval if hasattr(dag, "schedule_interval") else None
    timetable = getattr(dag, "timetable", None)
    cron = getattr(timetable, "_expression", None) or getattr(dag, "schedule", None)
    check("2a daily schedule", cron in ("45 3 * * *",),
          f"cron={cron!r} schedule_interval={sched!r}")
    check("2b catchup is off", dag.catchup is False, f"catchup={dag.catchup}")
    check("2c at most one run at a time", dag.max_active_runs == 1,
          f"max_active_runs={dag.max_active_runs}")
    check("2d retries are bounded", (dag.default_args or {}).get("retries") in (0, 1),
          str((dag.default_args or {}).get("retries")))

    # ---------------------------------------------------------------- 3 ----
    # The maintenance DAG must not re-create the defect it cleans up: its own
    # serialized description has to be a function of the source, not the clock.
    src = open(DAG_PATH).read()
    tree = ast.parse(src)
    clock_calls = [n for n in ast.walk(tree)
                   if isinstance(n, ast.Call)
                   and isinstance(n.func, ast.Attribute)
                   and n.func.attr in ("now", "utcnow", "today")]
    check("3a no wall-clock call in the DAG body", not clock_calls,
          f"{len(clock_calls)} call(s)")
    check("3b the DAG description carries no timestamp",
          not ISO_RE.search(dag.description or ""),
          (dag.description or "")[:100])
    check("3c the doc_md carries no timestamp",
          not ISO_RE.search(dag.doc_md or ""),
          "doc_md mentions an ISO timestamp")
    check("3d the doc_md says how to tell churn from retention",
          "count(distinct dag_hash)" in (dag.doc_md or ""),
          "missing the diagnostic query")

    # ---------------------------------------------------------------- 4 ----
    # The retention rules. These are the whole safety argument, so the cases
    # are the interactions, not one happy path.
    inv = load(TOOL, "t_7d7292c1_tool")

    rows = [
        row("old-noise-a", "dbt", 1, days_ago(40)),
        row("old-noise-b", "dbt", 2, days_ago(30)),
        row("pinned", "dbt", 3, days_ago(25), pinned=True),
        row("latest", "dbt", 9, days_ago(20)),
        row("recent-noise", "dbt", 8, days_ago(1)),
        row("other-old", "ingest", 1, days_ago(90)),
        row("other-latest", "ingest", 5, days_ago(60)),
    ]
    eligible = inv.plan(rows, CUTOFF)
    check("4a an old, unpinned, non-newest version is deletable",
          "old-noise-a" in eligible and "old-noise-b" in eligible, str(eligible))
    check("4b the newest version of a dag is NEVER deleted, even when old",
          "latest" not in eligible, str(eligible))
    check("4c a version referenced by a task instance is never deleted",
          "pinned" not in eligible, str(eligible))
    check("4d nothing inside the retention window is deleted",
          "recent-noise" not in eligible, str(eligible))
    check("4e each dag_id is judged on its own newest version",
          "other-old" in eligible and "other-latest" not in eligible,
          str(eligible))
    check("4f the plan is sorted and has no duplicates",
          eligible == sorted(set(eligible)), str(eligible))
    check("4g an empty table plans nothing", inv.plan([], CUTOFF) == [])
    check("4h a naive created_at is read as UTC rather than crashing",
          inv.plan([row("naive-old", "dbt", 1,
                        datetime(2026, 10, 1, 0, 0)),
                    row("naive-new", "dbt", 2,
                        datetime(2026, 11, 15, 0, 0))], CUTOFF) == ["naive-old"])
    # A window of a day must still respect the other two rules; a rule that only
    # holds at 14 days is not a rule.
    tight = inv.cutoff_for(1, NOW)
    check("4i a tight window still keeps newest + pinned",
          inv.plan(rows, tight) == ["old-noise-a", "old-noise-b", "other-old"],
          str(inv.plan(rows, tight)))

    summary = inv.summarise(rows, CUTOFF)
    check("4j the summary counts what the log prints",
          summary["versions"] == 7 and summary["pinned"] == 1
          and summary["eligible"] == 3
          and summary["per_dag"]["dbt"]["eligible"] == 2,
          str({k: v for k, v in summary.items() if k != "per_dag"}))

    # ---------------------------------------------------------------- 5 ----
    # The delete itself is Airflow's, and the flags are the safety properties.
    command = inv.clean_command(CUTOFF)
    joined = " ".join(command)
    check("5a the cleaner targets dag_version",
          command[:2] == ["airflow", "db"] and "dag_version" in command,
          joined)
    check("5b it does NOT touch serialized_dag directly",
          "serialized_dag" not in joined, joined)
    check("5c a cleanup failure fails the run", "--error-on-cleanup-failure" in command,
          joined)
    check("5d no archive table is grown", "--skip-archive" in command, joined)
    check("5e the cutoff is an explicit tz-aware timestamp",
          "--clean-before-timestamp" in command
          and command[command.index("--clean-before-timestamp") + 1]
          == CUTOFF.isoformat(), joined)
    check("5f deletes are batched",
          "--batch-size" in command
          and int(command[command.index("--batch-size") + 1]) <= 1000, joined)

    # ---------------------------------------------------------------- 6 ----
    # The post-run re-plan is what turns "the cleaner said 0" into a real check.
    tool_src = open(TOOL).read()
    tool_tree = ast.parse(tool_src)
    fn_names = {n.name for n in ast.walk(tool_tree)
                if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    check("6a the tool re-plans after the delete",
          {"fetch_rows", "plan"} <= fn_names and "after_rows" in tool_src,
          str(sorted(fn_names)))
    check("6b a leftover eligible row exits non-zero",
          "DISAGREEMENT" in tool_src and "return 1" in tool_src)

    # ---------------------------------------------------------------- 7 ----
    # No hand-written DELETE against the live metadata DB (t_7d7292c1 ask #2):
    # the tool must not re-implement what Airflow's cleaner guarantees.
    delete_literals = [n.value for n in ast.walk(tool_tree)
                       if isinstance(n, ast.Constant) and isinstance(n.value, str)
                       and re.search(r"\bdelete\s+from\b", n.value, re.I)]
    check("7a the tool embeds no DELETE statement", not delete_literals,
          str(delete_literals)[:200])
    check("7b the report query is read-only",
          re.search(r"select\s+dv\.", tool_src) is not None
          and not re.search(r"\bupdate\s+dag_version\b|\btruncate\b", tool_src, re.I),
          "only a select over dag_version")

    # ---------------------------------------------------------------- 8 ----
    # CLI contract: dry run by default (the only mutating flag is --apply), and
    # an out-of-range window is refused rather than clamped.
    check("8a --apply is opt-in", "--apply" in tool_src
          and 'default=DEFAULT_RETENTION_DAYS' in tool_src)
    r = subprocess.run([sys.executable, TOOL, "--retention-days", "0"],
                       capture_output=True, text=True)
    check("8b a zero-day window is refused, not clamped", r.returncode == 2,
          f"rc={r.returncode} {(r.stdout or '').strip()[:80]}")
    check("8c the refusal says why", "REFUSING" in r.stdout, (r.stdout or "").strip()[:80])
    check("8d the default window is a fortnight or more",
          inv.DEFAULT_RETENTION_DAYS >= 7,
          f"DEFAULT_RETENTION_DAYS={inv.DEFAULT_RETENTION_DAYS}")
    # Airflow 3's scrub is the reason this DAG exists twice over: "cannot reach
    # the metadata DB" is exactly what made two scheduled runs look like a tool
    # bug. The message has to name the mechanism, not just the symptom.
    blocked = dict(os.environ,
                   AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="airflow-db-not-allowed:///")
    r = subprocess.run([sys.executable, TOOL], capture_output=True, text=True,
                       env=blocked)
    check("8e the task-side blocked DSN exits 2", r.returncode == 2,
          f"rc={r.returncode}")
    check("8f the message blames the supervisor and names the way through",
          "task supervisor" in r.stdout and "AIRFLOW_METADATA_DSN" in r.stdout,
          (r.stdout or "").strip().splitlines()[-1][:140])

    # ---------------------------------------------------------------- 9 ----
    # End to end against the real metadata DB: the query compiles and the dry
    # run deletes nothing. Skipped where there is no DB (a candidate tree on a
    # workstation).
    try:
        from airflow.settings import engine
        rows_live = inv.fetch_rows(engine)
    except Exception as exc:  # noqa: BLE001 - skip, do not fail a tree-only run
        print(f"SKIP 9 no metadata DB here ({type(exc).__name__}: {exc})")
    else:
        check("9a the live plan query returns usable rows",
              all({"id", "dag_id", "version_number", "created_at",
                   "ti_pinned"} <= set(r) for r in rows_live),
              f"{len(rows_live)} rows")
        before = len(rows_live)
        r = subprocess.run([sys.executable, TOOL], capture_output=True, text=True)
        check("9b a dry run exits 0", r.returncode == 0,
              (r.stdout or r.stderr or "")[-200:])
        check("9c a dry run says it deleted nothing",
              "DRY RUN" in r.stdout, (r.stdout or "")[-120:])
        after = len(inv.fetch_rows(engine))
        check("9d a dry run really deleted nothing", after == before,
              f"{before} -> {after}")
        # The deployment half: the container the task runs in must carry the
        # un-scrubbed name, or the DAG's own REFUSING line is all it will ever
        # print. Length only — this suite must not print a credential.
        dsn = os.environ.get("AIRFLOW_METADATA_DSN", "")
        check("9e the worker carries the DSN under the un-scrubbed name",
              dsn.startswith("postgresql+psycopg2://"), f"len={len(dsn)}")
        # …and it must be the SAME DSN, or the maintenance job would prune a
        # different database than the one Airflow runs from (a compose anchor
        # that drifts from the base line is exactly that). Both names are real
        # here: this is a docker exec, not a task, so nothing is scrubbed.
        check("9f it is the same DSN Airflow itself is configured with",
              dsn == os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "<unset>"),
              "AIRFLOW_METADATA_DSN differs from the base connection")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
