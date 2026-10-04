#!/usr/bin/env python3
"""Run ONE ingest task's load path against the live source, in-process.

The DAG needs the scheduler and a free slot to run a single task, and CT107 is
another session's window. This calls `ingest_table` directly with the same
arguments TABLE_CONFIGS gives it, so the load that runs is the load that would
run — the probe, the flag guard, the paging and the reconciliation are all the
real code. What it does NOT do is hold the DAG-level single-writer lock, so it
must not be run while a `grocery_ingest_api` run is in flight.

Run:  docker exec airflow-worker python3 /tmp/ingest_one_table.py pos_customers
"""
import sys

sys.path.insert(0, "/opt/airflow/dags")
import importlib.util  # noqa: E402

spec = importlib.util.spec_from_file_location(
    "gia", "/opt/airflow/dags/grocery_ingest_api.py")
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

task_id = sys.argv[1]
cfg = next((c for c in gia.TABLE_CONFIGS if c[0] == task_id), None)
if cfg is None:
    print(f"unknown task {task_id}; have "
          f"{sorted(c[0] for c in gia.TABLE_CONFIGS)}")
    sys.exit(2)

print(f"=== {task_id} ===\n  {cfg}")


class _Ti:
    def xcom_pull(self, task_ids=None):
        return []


class _Ctx(dict):
    pass


ctx = _Ctx(
    params=None,
    ti=_Ti(),
    dag=gia.dag,
    # `cut_from` for pos_customers is empty — nothing references it — so the
    # fallback is its own task start, which is correct for a full load.
    run_id="manual__inprocess_probe",
)

result = gia.ingest_table(cfg[0], cfg[1], cfg[2], cfg[3], cfg[4],
                          cfg[5], cfg[6], cfg[7], cfg[8], (), **ctx)
print("\nRESULT:", result)