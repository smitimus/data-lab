#!/usr/bin/env python3
"""
Freshness-history guards for t_c033bbf2
======================================
What this proves, and why each part is load-bearing:

  The feature. `dbt source freshness` results used to exist only as Airflow task
  log text. That is not history — logs are rotated and truncated, so "was
  raw_pos.products stale yesterday, and for how long?" had no answer in the EDW.
  `ops.source_freshness_history` now holds one row per (check, source), written by
  `dags/tools/record_source_freshness.py`.

  The trap that decides whether it works. `dbt source freshness` exits NON-ZERO
  when a source is stale, so the check task fails — which is the alerting path
  doing its job. A recording task on the default `all_success` trigger rule
  would then be SKIPPED, and the history would contain only the runs where
  everything was healthy: precisely the periods with nothing to investigate. So
  both DAGs must run the recorder with `all_done`, and this suite fails if that
  is ever reverted.

  The second trap. The recorder must not be able to BLOCK the pipeline. If it
  sat in the gating chain, a recorder bug would stop transforms, and a stale
  source would suppress its own record. So it must be a leaf, and the pipeline's
  dependency on `check_source_freshness` must be unchanged by this feature.

  The third. A source whose TABLE IS MISSING is omitted from dbt's report
  entirely (dbt logs `ERROR freshness of ...` and exits non-zero, but writes no
  row — verified on CT107 against dbt 1.11.12). The recorder therefore takes its
  source list from the dbt MANIFEST and synthesizes an `error` row for any
  declared source the report omits. A recorder that trusted the report alone
  would store nothing at the exact moment the table is most worth watching.
  Checks 4a/4b pin that reconciliation in the loader's own code, with no
  database.

Cases:
  1a grocery_freshness has a record_source_freshness task
  1b grocery_dbt has one too
  1c both invoke the loader script (not a hand-rolled inline command)
  2a both use trigger_rule all_done   <- the healthy-runs-only trap
  2b the recorder is downstream of check_source_freshness in both
  3a grocery_dbt: the recorder is a LEAF (cannot block transforms)
  3b grocery_dbt: check_source_freshness still gates the pipeline
  3c grocery_dbt: staging is still ONE dbt invocation (t_b48af51f)
  4a the loader reconciles report rows against MANIFEST-declared sources
  4b a manifest-only source becomes an explicit 'error' row
  4c the loader's status vocabulary matches dbt's FreshnessStatus exactly
  4d the history table is keyed so a source BLOCK rename cannot fork history
  4e  the loader's exit code treats a re-run of the same check as SUCCESS
  6a grocery_freshness is NOT on the pipeline's 6-hourly tick          <- t_5cbddf8b
  6b/6c check + recorder use the same PRIVATE --target-path (target/freshness)
  6d check waits for no ingest in flight (wait_for_loads_at_rest)
  6e load_json re-reads a torn (mid-write) artifact, then raises if still bad
  5  the DDL and the loader agree on the column list

Run INSIDE the airflow-worker container (needs airflow, and psycopg2 for an
import-only check — the cases themselves touch no database):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_freshness_history.py

Paths are overridable so the suite can be pointed at a candidate tree
(DAGS_DIR, LOADER). Exit code 0 = pass, 1 = at least one claim is broken.
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
import tempfile

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
LOADER = os.environ.get("LOADER", os.path.join(DAGS_DIR, "tools",
                                               "record_source_freshness.py"))
# The DAGs import `pipeline_dag` (and it imports `pipeline_alerts`) by BARE
# module name. Airflow's DagBag puts the DAG file's own directory on sys.path
# before loading it, so this suite does the same — otherwise the load fails with
# ModuleNotFoundError even though the deployed DAGs parse fine. Prepended, so a
# candidate tree's copy of a module wins over anything sitting in the suite's
# own directory.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

# dbt's freshness status vocabulary, from dbt/artifacts/schemas/results.py
# (`class FreshnessStatus(StrEnum)`: Pass/Warn/Error/RuntimeErr). Verbatim from
# the pinned dbt; the loader's DDL CHECK constraint must cover exactly these.
DBT_STATUSES = ("pass", "warn", "error", "runtime error")

PASS: list[str] = []
FAIL: list[str] = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load_dag(filename):
    path = os.path.join(DAGS_DIR, filename)
    spec = importlib.util.spec_from_file_location(f"t_c033bbf2_{filename[:-3]}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod.dag


def load_loader():
    spec = importlib.util.spec_from_file_location("t_c033bbf2_loader", LOADER)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def main():
    # --------------------------------------------------------------- DAGs ----
    fresh = load_dag("grocery_freshness.py")
    dbtd = load_dag("grocery_dbt.py")

    for label, dag in (("grocery_freshness", fresh), ("grocery_dbt", dbtd)):
        rec = dag.task_dict.get("record_source_freshness")
        check(f"1a/1b {label}: has a record_source_freshness task", rec is not None)
        if rec is None:
            continue
        cmd = getattr(rec, "bash_command", "") or ""
        check(f"1c {label}: the task invokes the loader script",
              "record_source_freshness.py" in cmd, cmd.strip()[:80])
        # 2a: the trap. all_success would record only healthy runs.
        # Compared on the enum's VALUE, not str(): Airflow 3.3 keeps trigger_rule
        # as a TriggerRule enum whose str() is "TriggerRule.ALL_DONE" while its
        # value is "all_done" — so `str(...) == "all_done"` fails against a DAG
        # that is provably correct (verified: the enum reprs as
        # <TriggerRule.ALL_DONE: 'all_done'>).
        rule = getattr(rec, "trigger_rule", None)
        rule_value = getattr(rule, "value", rule)
        check(f"2a {label}: recorder uses trigger_rule=all_done",
              rule_value == "all_done",
              f"trigger_rule={rule!r}")
        # 2b: it must hang off the check, not off nothing.
        check(f"2b {label}: recorder is downstream of check_source_freshness",
              "check_source_freshness" in rec.upstream_task_ids,
              f"upstream={sorted(rec.upstream_task_ids)}")

    rec = dbtd.task_dict.get("record_source_freshness")
    chk = dbtd.task_dict.get("check_source_freshness")
    if rec is not None and chk is not None:
        # 3a: a recorder in the gating chain could stop transforms.
        check("3a grocery_dbt: recorder is a LEAF (cannot block transforms)",
              len(rec.downstream_task_ids) == 0,
              f"downstream={sorted(rec.downstream_task_ids)}")
        # 3b: and the pipeline must STILL depend on the freshness check, so a
        # stale source stops the run exactly as it did before this feature.
        check("3b grocery_dbt: check_source_freshness still gates the pipeline",
              "dbt_test_sources" in chk.downstream_task_ids,
              f"downstream={sorted(chk.downstream_task_ids)}")

    staging_runs = [t.task_id for t in dbtd.tasks
                    if t.task_id.startswith("staging.") and "dbt run" in (t.bash_command or "")]
    check("3c grocery_dbt: staging is still ONE dbt invocation (t_b48af51f)",
          len(staging_runs) == 1, str(staging_runs))

    # ------------------------------------------------------------- loader ----
    if not os.path.exists(LOADER):
        check(f"loader present at {LOADER}", False)
        print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
        sys.exit(1)

    src = open(LOADER).read()
    loader = load_loader()

    # 4a: the manifest must be consulted, not just the report. Reading the
    # report alone is the bug this whole design exists to avoid.
    check("4a the loader reads the dbt MANIFEST, not only the report",
          "manifest.json" in src and "manifest" in src,
          "declared sources come from target/manifest.json")
    check("4a the loader reconciles report results against declared sources",
          hasattr(loader, "build_rows") and "declared" in
          inspect_source(loader.build_rows),
          "build_rows(report, declared) iterates the declared set")

    # 4b: a manifest-only source must become an explicit error row.
    report = {"metadata": {"generated_at": "2026-01-01T00:00:00.000000Z"},
              "results": []}
    declared = {
        "source.grocery.raw_pos.gone_table": {
            "schema": "raw_pos", "table": "gone_table",
            "warn_after_count": 24, "warn_after_period": "hour",
            "error_after_count": 48, "error_after_period": "hour",
        },
    }
    rows = loader.build_rows(report, declared)
    check("4b a source missing from dbt's report is still recorded",
          len(rows) == 1, f"rows={len(rows)}")
    check("4b ...and it is recorded as 'error', not dropped",
          bool(rows) and rows[0]["status"] == "error",
          f"status={rows[0]['status']!r}" if rows else "no row")
    check("4b ...with a message explaining the absence",
          bool(rows) and bool(rows[0]["message"]),
          f"message={rows[0]['message']!r}" if rows else "")

    # A source with no freshness block is never checked by dbt; recording it
    # would be a phantom error.
    rows_nf = loader.build_rows(report, {
        "source.grocery.raw_pos.unchecked": {
            "schema": "raw_pos", "table": "unchecked",
            "warn_after_count": None, "warn_after_period": None,
            "error_after_count": None, "error_after_period": None,
        },
    })
    check("4b a declared source with NO freshness is skipped (no phantom error)",
          rows_nf == [], f"rows={len(rows_nf)}")

    # 4c: the vocabulary must match dbt's exactly, or the CHECK rejects reality.
    check("4c the loader knows exactly dbt's four statuses",
          tuple(sorted(loader.KNOWN_STATUSES)) == tuple(sorted(DBT_STATUSES)),
          f"loader={sorted(loader.KNOWN_STATUSES)} dbt={sorted(DBT_STATUSES)}")

    # 4d: keying on unique_id would fork history when a source block is
    # renamed (verified: raw_pos -> raw_pos_renamed moves the id).
    ddl = loader.DDL.lower()
    check("4d the history key is (timestamp, schema, table), not dbt's unique_id",
          "primary key (snapshotted_at, source_schema, source_table)" in ddl,
          "a source BLOCK rename must not fork the series")
    pk = ""
    if "primary key" in ddl:
        pk = ddl.split("primary key")[1].split(")")[0]
    check("4d unique_id is kept as a plain column for traceability, not in the key",
          "unique_id" in ddl and "unique_id" not in pk,
          f"primary key=({pk.strip()})")

    # 4e: the EXIT CODE, which is the fourth thing that silently decides whether
    # this works in production. Success is "the check is on record", not "this
    # invocation inserted rows": re-recording the same check (an Airflow retry, a
    # manual re-trigger, or grocery_freshness and grocery_dbt both recording one
    # check) inserts 0 rows by design, because the (snapshotted_at, schema, table)
    # key already exists. An earlier version returned non-zero whenever
    # `recorded == 0`, which would have failed the task on every single retry —
    # and it was only caught by reading a live re-run's own output
    # ("recorded": 0, "rows": 32, rc=1), not by any test. So the predicate is
    # pinned here.
    src_main = src.split("def main_run")[1] if "def main_run" in src else ""
    check("4e exit code keys on rows BUILT, not rows INSERTED",
          'summary.get("rows")' in src_main and 'summary.get("recorded")' not in src_main,
          "a re-run of the same check must exit 0 (idempotence is success)")

    # 5: DDL and insert must not drift apart in column count/order.
    cols_in_ddl = []
    m = re.search(r"create table.*?\((.*?)\n\);", src, re.S)
    if m:
        for line in m.group(1).splitlines():
            line = line.strip()
            if not line or line.startswith("--"):
                continue
            name = line.split()[0]
            if name.lower() not in ("primary", "check", "unique", "constraint"):
                cols_in_ddl.append(name)
    m2 = re.search(r"insert into \{schema\}\.\{table\} \((.*?)\)\s*values", src, re.S)
    cols_in_insert = [c.strip() for c in m2.group(1).split(",")] if m2 else []
    check("5 the DDL columns and the INSERT columns agree exactly",
          cols_in_ddl == cols_in_insert,
          f"ddl={len(cols_in_ddl)} insert={len(cols_in_insert)}"
          + ("" if cols_in_ddl == cols_in_insert else f" {cols_in_ddl} != {cols_in_insert}"))

    # The CHECK constraint must enumerate dbt's vocabulary.
    check("5 the status CHECK constraint covers all four dbt statuses",
          all(f"'{s}'" in ddl for s in DBT_STATUSES),
          "a new dbt status must fail loudly, not vanish")

    # ------------------------------------------------- decoupling (t_5cbddf8b) --
    # The monitoring DAG used to share grocery_complete_pipeline's `0 */6 * * *`
    # tick and the transform's `target/`. On test/107 that read a raw table
    # mid-reload (`ERROR STALE` on raw_transport.load_items during the ingest's
    # TRUNCATE/INSERT) and a torn target/sources.json (JSONDecodeError at the
    # same char offset on both attempts, while grocery_dbt ran dbt in the same
    # project). Three decouplings, each pinned here.

    # 6a: the monitoring check is not on the pipeline's tick.
    fresh_schedule = getattr(fresh, "schedule", None)
    check("6a grocery_freshness is NOT on the pipeline tick (0 */6 * * *)",
          isinstance(fresh_schedule, str) and fresh_schedule != "0 */6 * * *",
          f"schedule={fresh_schedule!r}")

    chk_cmd = getattr(fresh.task_dict.get("check_source_freshness"),
                      "bash_command", "") or ""
    rec_fresh = fresh.task_dict.get("record_source_freshness")
    rec_fresh_cmd = getattr(rec_fresh, "bash_command", "") or ""

    def target_path_of(command):
        m = re.search(r"--target-path\s+(\S+)", command)
        return m.group(1) if m else None

    chk_target = target_path_of(chk_cmd)
    rec_target = target_path_of(rec_fresh_cmd)
    # 6b: the check writes its artifacts to its OWN target directory, not to
    # the project's `target/` (which grocery_dbt rewrites).
    check("6b check_source_freshness uses its own --target-path (not the transform's target/)",
          chk_target is not None and chk_target.rstrip("/").split("/")[-1] != "target",
          f"--target-path={chk_target!r}")
    # 6c: the recorder reads the SAME private directory the check just wrote.
    check("6c record_source_freshness reads that same private --target-path",
          rec_target is not None and rec_target == chk_target,
          f"check={chk_target!r} record={rec_target!r}")

    # 6d: the check cannot run while an ingest is in flight — a full-reload
    # route is TRUNCATE then INSERT, so a check overlapping one reads a table
    # that is legitimately empty.
    chk_fresh = fresh.task_dict.get("check_source_freshness")
    upstream = getattr(chk_fresh, "upstream_task_ids", set())
    waiter = fresh.task_dict.get("wait_for_loads_at_rest")
    check("6d check_source_freshness waits for no ingest in flight",
          waiter is not None and "wait_for_loads_at_rest" in upstream,
          f"upstream={sorted(upstream)}")

    # 6e: an artifact torn mid-write is retried, and an artifact that is still
    # malformed raises after the attempts are spent (never recorded as empty).
    workdir = tempfile.mkdtemp(prefix="t_5cbddf8b_")
    torn_path = os.path.join(workdir, "sources.json")
    with open(torn_path, "w") as fh:
        fh.write('{"metadata": {"generated_at": "2026-01-01T00:00:00Z"}, "resul')
    calls = []

    def complete_the_write(_delay):
        calls.append(1)
        with open(torn_path, "w") as fh:
            fh.write('{"metadata": {"generated_at": "2026-01-01T00:00:00Z"}, '
                     '"results": []}')

    recovered = loader.load_json(torn_path, attempts=3, delay=0, sleep=complete_the_write)
    check("6e a torn JSON artifact is re-read and parsed",
          isinstance(recovered, dict) and "metadata" in recovered and len(calls) == 1,
          f"reads_retried={len(calls)}")
    still_torn = os.path.join(workdir, "still_torn.json")
    with open(still_torn, "w") as fh:
        fh.write('{"results": [')
    raised = False
    tries = []

    def count_only(_delay):
        tries.append(1)

    try:
        loader.load_json(still_torn, attempts=3, delay=0, sleep=count_only)
    except json.JSONDecodeError:
        raised = True
    check("6e an always-malformed artifact still raises after the attempts",
          raised and len(tries) == 2, f"sleeps={len(tries)} raised={raised}")

    # 6f: the loader honours --target-path (the recorder's side of 6c).
    check("6f record_source_freshness.py accepts --target-path",
          "--target-path" in src and "target_path" in inspect_source(loader.record),
          "flag + record(..., target_path=…)")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


def inspect_source(func):
    """The parameter names of a function, for asserting on its contract."""
    import inspect
    return " ".join(inspect.signature(func).parameters)


if __name__ == "__main__":
    main()