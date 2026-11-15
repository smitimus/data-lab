#!/usr/bin/env python3
"""
Volume-history guards for the ops volume recorder (`grocery_ops_volume`)
=======================================================================
What this proves, and why each part is load-bearing:

  The feature. "How much data are we generating?" had no answer from inside the
  platform — the numbers in `data-tests/AUDIT-2026-11-15.md` took a hand-written
  `information_schema` sweep plus a manual read of the source's
  `control.generation_stats`. `ops.edw_volume_history`, `ops.edw_database_size_history`,
  `ops.generator_volume_history` and `ops.generator_volume_daily` now record it every
  hour, written by `dags/tools/record_volume_history.py` from the `grocery_ops_volume`
  DAG.

  The traps this suite exists to keep closed:

  * **Independence of the two tasks.** They are separate because a source outage must
    not cost the EDW half its sample (and vice versa). One `>>` in the DAG would
    restore the coupling silently, and nothing else would notice — case 1c fails on it.
  * **`run_id` in the key.** A retry must repair its own snapshot instead of appending
    a second one, so the loader takes the AIRFLOW run id (`{{ run_id }}`), not `ds`
    (case 1d) and both writers upsert on it (cases 3a/2a).
  * **The regenerated source window.** `control.generation_stats` is deleted and
    rewritten by a forced backfill, with new `stat_id`s. An append-only copy would then
    hold two ledgers describing one day. Case 3d proves the write replaces whole
    simulation days, and case 3e proves a restarted `stat_id` sequence is detected
    instead of freezing the pull forever.
  * **Retention that actually bounds.** A metric of growth that grows without limit
    becomes the leak it was built to watch. Cases 3c/2b pin the day-aligned tick prune
    (a partial day would let the rollup under-count it) and every bounded constant.

Run INSIDE the airflow-worker container (needs airflow to import the DAG; the loader
cases need psycopg2 only for an import, and touch no database):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_ops_volume.py

Paths are overridable so the suite can be pointed at a candidate tree (DAGS_DIR,
LOADER). Exit code 0 = pass, 1 = at least one claim is broken.
"""
from __future__ import annotations

import importlib.util
import inspect
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
LOADER = os.environ.get("LOADER", os.path.join(DAGS_DIR, "tools",
                                               "record_volume_history.py"))
# Airflow's DagBag puts a DAG file's own directory on sys.path before loading it, and
# the DAGs import `pipeline_dag` by bare module name. Prepended so a candidate tree's
# copy wins over anything sitting in this suite's own directory.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load_dag(filename):
    path = os.path.join(DAGS_DIR, filename)
    spec = importlib.util.spec_from_file_location(f"t_5a0dbd70_{filename[:-3]}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod.dag


def load_loader():
    spec = importlib.util.spec_from_file_location("t_5a0dbd70_loader", LOADER)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fake connections — enough of psycopg2's surface to exercise the writers, with the
# SQL captured so the invariants can be asserted on what the code actually asked for.
# ---------------------------------------------------------------------------

class FakeCursor:
    def __init__(self, handlers=None, log=None):
        self.handlers = handlers or []
        self.calls = log if log is not None else []
        self.rowcount = 0
        self._result = None

    @staticmethod
    def _text(sql):
        """psycopg2's `sql.Composed.__str__` is a REPR, not the statement.

        Measured in the worker: `str(Composed([...]))` returns
        `"Composed([SQL('select count(*) from '), Identifier('raw_pos'), ...])"`, so a
        pattern match on `str(sql)` silently matches nothing and every assertion about
        the composed statements passes or fails for the wrong reason. `as_string()` is
        the real text.
        """
        if isinstance(sql, bytes):
            return sql.decode()
        as_string = getattr(sql, "as_string", None)
        if callable(as_string):
            try:
                return as_string(None)
            except Exception:  # noqa: BLE001 — placeholders needing a context
                return str(sql)
        return str(sql)

    def execute(self, sql, params=None):
        text = self._text(sql)
        self.calls.append((text, params))
        for pattern, result in self.handlers:
            if re.search(pattern, text, re.I | re.S):
                self._result = result
                self.rowcount = result[0] if result and isinstance(result[0], int) else 0
                return
        self._result = None
        self.rowcount = 0

    def fetchone(self):
        if isinstance(self._result, list):
            return self._result[0] if self._result else None
        return self._result

    def fetchall(self):
        return self._result or []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConn:
    def __init__(self, handlers=None):
        self.calls = []
        self.autocommit = False
        self.commits = 0
        self._handlers = handlers or []

    def cursor(self):
        return FakeCursor(self._handlers, self.calls)

    def commit(self):
        self.commits += 1

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def close(self):
        pass

    def sql_like(self, pattern):
        return [c for c in self.calls if re.search(pattern, c[0], re.I | re.S)]


def install_fake_execute_values(loader):
    """Replace `psycopg2.extras.execute_values` with a recorder.

    `execute_values` needs `cur.mogrify` and paginates in C, which is not worth faking.
    Patching it keeps the assertions on what the loader TOLD the driver to do — the
    column list, the conflict clause and the values — which is where the invariants are.
    """
    captured = []

    def fake(cur, sql, values, **kwargs):
        captured.append((cur, str(sql), list(values)))

    loader.psycopg2.extras.execute_values = fake
    return captured


def tick_tuple(stat_id, recorded_at, simulation_dt, pos, orders=1, tc=0,
               scenario="normal", wall=30000):
    return (stat_id, recorded_at, simulation_dt, simulation_dt.date(), pos, orders,
            tc, scenario, wall)


def main():
    if not os.path.exists(LOADER):
        check(f"loader present at {LOADER}", False)
        sys.exit(1)

    dag = load_dag("grocery_ops_volume.py")
    loader = load_loader()
    src = open(LOADER).read()

    # --------------------------------------------------------------- DAG -----
    edw_task = dag.task_dict.get("record_edw_volume")
    gen_task = dag.task_dict.get("record_generator_volume")
    check("1a the DAG has both snapshot tasks",
          edw_task is not None and gen_task is not None,
          f"tasks={sorted(dag.task_dict)}")

    if edw_task is not None and gen_task is not None:
        edw_cmd = getattr(edw_task, "bash_command", "") or ""
        gen_cmd = getattr(gen_task, "bash_command", "") or ""
        check("1b the EDW task invokes the loader with --target edw",
              "record_volume_history.py" in edw_cmd and "--target edw" in edw_cmd,
              edw_cmd.strip()[:90])
        check("1b the generator task invokes the loader with --target generator",
              "record_volume_history.py" in gen_cmd and "--target generator" in gen_cmd,
              gen_cmd.strip()[:90])
        # 1c: the whole reason this is one DAG with two roots. A dependency edge would
        # make a source outage suppress the EDW sample (or the reverse) — the coupling
        # the card's split exists to avoid.
        check("1c the two tasks have NO dependency edge (a source outage must not "
              "cost the EDW sample, or the reverse)",
              not (edw_task.upstream_task_ids or edw_task.downstream_task_ids
                   or gen_task.upstream_task_ids or gen_task.downstream_task_ids),
              f"edw up/down={sorted(edw_task.upstream_task_ids)}/{sorted(edw_task.downstream_task_ids)} "
              f"gen up/down={sorted(gen_task.upstream_task_ids)}/{sorted(gen_task.downstream_task_ids)}")
        # 1d: `ds` is identical for a retry, so keying history on it would append a
        # second snapshot instead of repairing the first.
        check("1d the run id comes from the run context ({{ run_id }}), not ds",
              "{{ run_id }}" in edw_cmd and "{{ run_id }}" in gen_cmd
              and "{{ ds }}" not in edw_cmd and "{{ ds }}" not in gen_cmd,
              "a retry must repair its own snapshot, not append one")
        for task in (edw_task, gen_task):
            check(f"1e {task.task_id}: has an execution timeout",
                  getattr(task, "execution_timeout", None) is not None,
                  f"execution_timeout={getattr(task, 'execution_timeout', None)}")

    # Airflow 3 has no `dag.schedule_interval`; the timetable is the object, and a cron
    # timetable exposes the expression it was built from.
    timetable = getattr(dag, "timetable", None)
    cron = (getattr(timetable, "cron", None) or getattr(timetable, "expression", None)
            or getattr(timetable, "_expression", None))
    check("1f the DAG is hourly",
          str(cron) == "35 * * * *", f"timetable={timetable!r} cron={cron!r}")
    check("1f ...and it does not land inside the 6-hourly ingest, which starts ON the "
          "hour and reloads raw tables under an ACCESS EXCLUSIVE lock (a :05 sweep would "
          "record NULL counts for every table the ingest was rewriting)",
          str(cron) == "35 * * * *", f"cron={cron!r}")
    check("1f ...one run at a time", dag.max_active_runs == 1, f"max_active_runs={dag.max_active_runs}")
    check("1f ...and it never backfills a stack of missed hours", dag.catchup is False,
          f"catchup={dag.catchup}")

    # ------------------------------------------------------------ retention ---
    check("2b every retention window is a bounded number of days",
          all(isinstance(getattr(loader, n), int) and 0 < getattr(loader, n) <= 1000
              for n in ("EDW_RETENTION_DAYS", "GENERATOR_TICK_RETENTION_DAYS",
                        "GENERATOR_DAILY_RETENTION_DAYS")),
          f"edw={loader.EDW_RETENTION_DAYS} tick={loader.GENERATOR_TICK_RETENTION_DAYS} "
          f"daily={loader.GENERATOR_DAILY_RETENTION_DAYS}")
    check("2b the day-grain rollup outlives the tick detail",
          loader.GENERATOR_DAILY_RETENTION_DAYS > loader.GENERATOR_TICK_RETENTION_DAYS,
          "otherwise pruning the detail would blank the chart series")

    # ------------------------------------------------------ source coverage ---
    check("2c the pull is keyed on the source's monotone stat_id",
          "where stat_id > %s" in src, "resumable, and exact")
    check("2c the replace set is a WHOLE simulation day",
          "pull_days" in src and "t.simulation_date = any(%s)" in src,
          "a regenerated window must not leave the old generation beside it")
    check("2d a restarted source sequence is detected instead of freezing the pull",
          "source_max_stat_id" in src and "source_reset" in src,
          "stat_id < our watermark would otherwise make every pull a no-op")

    # 2e: the day-grain read must not be a naive sum over snapshots. The first day this
    # table existed on dev summed to 59 GB for a 15.9 GB database after 16 runs, because
    # `sum(total_bytes) group by captured_at::date` multiplies by the number of runs —
    # and the card that asked for the table wrote its verify command that way.
    ddl_lower = loader.DDL.lower()
    check("2e a day-grain VIEW exists so a per-day total is not a sum over snapshots",
          "create or replace view" in ddl_lower and "edw_volume_daily" in ddl_lower
          and "distinct on" in ddl_lower,
          "the last run of each day, not every run")
    view_sql = ddl_lower.split("create or replace view", 1)[1] if "create or replace view" in ddl_lower else ""
    check("2e ...and it selects the LAST snapshot of each day, not the first",
          "captured_at desc" in view_sql,
          "the first snapshot of a day would report yesterday's size for a day that grew")

    # ------------------------------------------------------- behaviour: writes -
    captured = install_fake_execute_values(loader)

    # 3a: replace_days must DELETE the touched days first, then upsert on stat_id.
    edw = FakeConn()
    rows = [{"stat_id": 11, "recorded_at": datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
             "simulation_dt": datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
             "simulation_date": date(2026, 11, 1),
             "pos_transactions_generated": 9, "orders_generated": 1,
             "timeclock_events_generated": 0, "scenario_tag": "normal",
             "wall_clock_ms": 30000}]
    with edw.cursor() as cur:
        days, written = loader.replace_days(cur, rows, "run-1",
                                            datetime(2026, 11, 15, tzinfo=timezone.utc))
    deletes = edw.sql_like(r"delete from ops\.generator_volume_history")
    check("3a replace_days deletes the touched simulation days before inserting",
          bool(deletes) and "simulation_date = any" in deletes[0][0]
          and deletes[0][1] == ([date(2026, 11, 1)],),
          f"delete params={deletes[0][1] if deletes else None}")
    check("3a ...and the day list is exactly the days the pulled ticks touch",
          days == 1 and written == 1, f"days={days} written={written}")
    insert_sql = captured[-1][1] if captured else ""
    check("3a the insert upserts on stat_id (a retry cannot duplicate a tick)",
          "on conflict (stat_id) do update" in insert_sql.lower(), insert_sql[:60])

    # 3b: the rollup is derived from the tick table and upserted per day.
    edw = FakeConn()
    with edw.cursor() as cur:
        loader.refresh_daily(cur, [date(2026, 11, 1)])
    roll_calls = edw.sql_like(r"insert into ops\.generator_volume_daily")
    roll = roll_calls[0][0].lower() if roll_calls else ""
    check("3b the day rollup is computed from the stored ticks, grouped by day",
          "from ops.generator_volume_history" in roll and "group by simulation_date" in roll,
          "the tick table is the source of truth for the rollup")
    check("3b ...and upserts on simulation_date", "on conflict (simulation_date) do update" in roll)
    check("3b ...only for the days this pull touched",
          bool(roll_calls) and roll_calls[0][1] == ([date(2026, 11, 1)],),
          f"params={roll_calls[0][1] if roll_calls else None}")

    # 3c: retention. The tick prune must be DAY-ALIGNED and on simulation_date.
    edw = FakeConn()
    with edw.cursor() as cur:
        loader.prune_generator(cur)
    tick_del = edw.sql_like(r"delete from ops\.generator_volume_history")
    daily_del = edw.sql_like(r"delete from ops\.generator_volume_daily")
    check("3c the tick prune is day-aligned on simulation_date",
          bool(tick_del) and "simulation_date <" in tick_del[0][0]
          and "recorded_at" not in tick_del[0][0],
          "a partial day would let the rollup rebuild that day from survivors only")
    check("3c the daily prune uses its own (longer) window",
          bool(daily_del) and "simulation_date <" in daily_del[0][0],
          f"daily={loader.GENERATOR_DAILY_RETENTION_DAYS}d")

    # 3d: THE convergence test. The source regenerated day 2026-11-01: our copy holds
    # the old generation (stat_id 11, pos=9), the source now serves one tick with
    # stat_id 90 for that day. After the pull the day must hold ONLY the new truth.
    captured.clear()
    old_day = [tick_tuple(11, datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
                          datetime(2026, 11, 1, 10, tzinfo=timezone.utc), 9)]
    new_truth = [tick_tuple(90, datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
                            datetime(2026, 11, 1, 10, tzinfo=timezone.utc), 4)]
    edw = FakeConn(handlers=[
        (r"coalesce\(max\(stat_id\)", (11,)),
        (r"delete from ops\.generator_volume_history", (1,)),
        (r"count\(\*\), count\(distinct simulation_date\)", (1, 1, 4)),
    ])
    source = FakeConn(handlers=[
        (r"coalesce\(max\(stat_id\)", (90,)),
        (r"where stat_id > %s", [tick_tuple(90, datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
                                            datetime(2026, 11, 1, 10, tzinfo=timezone.utc), 4)]),
        (r"= any\(%s\)", new_truth),
    ])
    summary = loader.capture_generator(edw, "run-2", src_conn=source)
    delete_args = [c for c in edw.calls if "delete from ops.generator_volume_history" in c[0]]
    written_vals = captured[-1][2] if captured else []
    check("3d a regenerated day is REPLACED, not appended to",
          any(c[1] == ([date(2026, 11, 1)],) for c in delete_args)
          and [v[0] for v in written_vals] == [90],
          f"deleted days={[c[1] for c in delete_args]} written stat_ids={[v[0] for v in written_vals]}")
    check("3d ...and the whole day was re-read from the source, not just the new tick",
          any("= any(%s)" in c[0] for c in source.calls),
          "the day's truth comes from one query per touched day")
    check("3d the summary reports what was replaced",
          summary["replaced_days"] == 1 and summary["ticks_written"] == 1
          and summary["source_reset"] is False, f"summary={summary}")

    # 3e: a source reset (sequence restarted below our watermark) must not freeze.
    captured.clear()
    edw = FakeConn(handlers=[
        (r"coalesce\(max\(stat_id\)", (142012,)),
        (r"delete from ops\.generator_volume_history", (5,)),
        (r"count\(\*\), count\(distinct simulation_date\)", (2, 1, 7)),
    ])
    source = FakeConn(handlers=[
        (r"coalesce\(max\(stat_id\)", (5,)),
        (r"where stat_id > %s", [tick_tuple(1, datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
                                            datetime(2026, 11, 1, 10, tzinfo=timezone.utc), 3)]),
        (r"= any\(%s\)", [tick_tuple(1, datetime(2026, 11, 1, 10, tzinfo=timezone.utc),
                                     datetime(2026, 11, 1, 10, tzinfo=timezone.utc), 3)]),
    ])
    logs = []
    summary = loader.capture_generator(edw, "run-3", src_conn=source, log=logs.append)
    check("3e a restarted source sequence is detected and the copy is re-pulled",
          summary["source_reset"] is True and summary["watermark"] == 0
          and summary["new_ticks"] == 1, f"summary={summary}")
    check("3e ...loudly, naming the reset", any("sequence restarted" in m for m in logs),
          logs[0][:80] if logs else "no warning logged")
    pull_args = [c[1] for c in source.calls if "where stat_id > %s" in c[0]]
    check("3e ...from stat_id 0, not from the stale watermark",
          pull_args and pull_args[0][1] == 0, f"pull params={pull_args}")

    # 3f: CLI contract.
    check("3f --target is required and limited to the two halves",
          "choices=(\"edw\", \"generator\")" in src.replace("'", '"'), "")
    try:
        rc = loader.main(["--target", "edw"])
        missing_rc = rc
    except SystemExit as exc:  # argparse's own exit path
        missing_rc = exc.code
    check("3f a missing --run-id exits non-zero (the key would be empty)",
          missing_rc == 2, f"rc={missing_rc}")
    try:
        loader.run("nonsense", "run-4", edw_conn=FakeConn())
        raised = False
    except ValueError:
        raised = True
    check("3f an unknown target raises instead of guessing", raised)

    # ------------------------------------------------------- behaviour: sweep -
    # 4a: a relation that cannot be counted is RECORDED, not dropped and not zeroed.
    class RefusingCursor(FakeCursor):
        def execute(self, sql, params=None):
            # Match the COMPOSED text (see FakeCursor._text): `str()` on a psycopg2
            # Composed is a repr and would never match.
            text = self._text(sql)
            if "select count(" in text:
                raise Exception("canceling statement due to statement timeout")
            return super().execute(sql, params)

    cur = RefusingCursor()
    count, error = loader.count_relation(cur, "raw_pos", "transactions")
    check("4a an uncountable relation yields NULL + a reason, never a zero",
          count is None and "timeout" in (error or ""), f"count={count} error={error!r}")

    # 4b: the sweep is a census of pg_class, not of pg_stat_user_tables (which only
    # carries relations touched since the last stats reset: 95 there vs 136 relations).
    check("4b the relation sweep reads pg_class (tables + matviews), not pg_stat_user_tables",
          "pg_class" in loader.RELATION_SWEEP and "pg_stat_user_tables" not in loader.RELATION_SWEEP,
          "")
    check("4b ...filtered to relkind r/m and excluding catalogs/toast/temp",
          "relkind in ('r', 'm')" in loader.RELATION_SWEEP
          and "pg_toast" in loader.RELATION_SWEEP
          and "pg_temp" in loader.RELATION_SWEEP,
          "")
    check("4b ...and it reports bytes with pg_total_relation_size (heap + index + toast)",
          "pg_total_relation_size" in loader.RELATION_SWEEP, "")

    # 4c: the exact-count timeout is a real session setting, since `set local` is inert
    # under autocommit (the sweep runs with autocommit=True).
    calls_edw = FakeConn(handlers=[(r"pg_total_relation_size", []),
                                   (r"current_database", ("grocery", 1, 1))])
    check("4c the count timeout is bounded and applied session-wide",
          loader.COUNT_STATEMENT_TIMEOUT_MS > 0
          and "set statement_timeout" in src and "set local statement_timeout" not in src,
          f"{loader.COUNT_STATEMENT_TIMEOUT_MS} ms")

    # 4d: business-day cutting does not depend on a server session TimeZone.
    tz = loader._business_tz()
    check("4d the day boundary uses the configured zone",
          str(tz) == loader.BUSINESS_TZ, f"tz={tz} configured={loader.BUSINESS_TZ}")

    # 4e: the DDL and every INSERT agree on the column list (the drift that makes a
    # writer fail only in production). The DDL and the inserts are format strings, so
    # match their own placeholders rather than the resolved table names.
    for table, ddl_token, insert_token in (
            (loader.EDW_VOLUME_TABLE, "{edw_volume}", "{EDW_VOLUME_TABLE}"),
            (loader.EDW_DB_SIZE_TABLE, "{edw_db_size}", "{EDW_DB_SIZE_TABLE}"),
            (loader.GENERATOR_TICK_TABLE, "{gen_tick}", "{GENERATOR_TICK_TABLE}"),
    ):
        ddl_m = re.search(re.escape("create table if not exists {schema}." + ddl_token)
                          + r" \((.*?)\n\);", loader.DDL, re.S)
        cols_ddl = []
        if ddl_m:
            for line in ddl_m.group(1).splitlines():
                line = line.strip()
                if not line or line.startswith("--"):
                    continue
                name = line.split()[0]
                if name.lower() not in ("primary", "check", "unique", "constraint", ")"):
                    cols_ddl.append(name)
        ins_m = re.search(re.escape("insert into {schema}." + insert_token)
                          + r"\s*\((.*?)\)\s*values", src, re.S)
        cols_ins = [c.strip() for c in ins_m.group(1).split(",")] if ins_m else []
        check(f"4e {table}: DDL and INSERT column lists agree",
              bool(cols_ddl) and cols_ddl == cols_ins,
              f"ddl={cols_ddl} insert={cols_ins}")

    # 4f: the two EDW tables are keyed on run_id, and the rollup on the day.
    ddl = loader.DDL.lower()
    check("4f the EDW history is keyed (run_id, relation) so a retry repairs in place",
          "primary key (run_id, schema_name, table_name)" in ddl
          and "primary key (run_id, datname)" in ddl, "")
    check("4f the tick table is keyed on the source's stat_id",
          "stat_id                    bigint      primary key" in ddl
          or "stat_id bigint primary key" in re.sub(r"\s+", " ", ddl), "")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        for f in FAIL:
            print(f"  FAILED: {f}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
