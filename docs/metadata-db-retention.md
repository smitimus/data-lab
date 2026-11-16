# Airflow metadata DB: why `serialized_dag` grew, and what now bounds it

Card: `t_7d7292c1`. Measurements taken on **dev/106** (long-running Airflow
3.3.0 metadata DB) at HEAD `90c74399bf`; the fix was verified on the slot
rebuilt at `d2782c1` and is described at the end.

## The symptom

`docker exec airflow-apiserver airflow dags list` printed **635 rows for
`grocery_dbt` and 1,122 for `grocery_ingest_api`**, every one pointing at the
same fileloc. 410 KB of output for 9 DAG ids. The `dag` table was correct (one
row per dag_id) — the duplication was purely in the version tables. On the
freshly rebuilt test slot (`serialized_dag` = 1 row per dag) the list was clean,
so it read like "an old slot is noisy" rather than "something is writing rows".

## Airflow 3.3.0 is not at fault — it de-duplicates on `dag_hash`

`airflow/models/serialized_dag.py:689` (installed 3.3.0):

```python
if (
    serialized_dag_hash == new_serialized_dag.dag_hash
    and dag_version
    and dag_version.bundle_name == bundle_name
):
    # Serialized content is unchanged, so we don't create a new DagVersion.
    ...
    return False
```

A parse whose serialized content hashes the same as the stored one is a no-op.
A new `dag_version` (and its `serialized_dag` row, which is unique on
`dag_version_id`) is written only when the **content** changed and the newest
version already carries task instances. So the growth means the content really
was changing — on every parse.

**Measured, not inferred.** Two `serialized_dag` rows for `grocery_dbt` twelve
hours apart, compared field by field: the only differences were
`dag.doc_md` and `dag.description`, and the only differing text inside them was

```
generated 2026-11-16T00:43:45.749900Z   →   generated 2026-11-16T13:33:22.137700Z
```

That is `dbt_inventory.Inventory.provenance()` publishing the dbt manifest's
`metadata.generated_at`. Every dbt command rewrites `target/manifest.json` with
a new `generated_at`, and `grocery_dbt` runs seven dbt commands per pipeline run
(source freshness, staging, sources test, intermediate, snapshots, marts,
marts test). The dag-processor (`min_file_process_interval = 30 s`) then picks
up each new hash and writes a version — hence bursts of three or four rows 30
seconds apart, and ~19 rows in 12 hours on a slot with two dbt runs.

So: **the DAG's serialized definition was a function of the clock**, not of the
project. Nothing upstream to pin or upgrade; a version bump would not have
changed it.

`grocery_ingest_api`'s 1,122 rows predate today's tree and that metadata DB is
gone (wiped in the 2026-11-16 reset), so its exact trigger was never measured.
It is the same class — content that moves per parse — and the same fix applies.

## What changed

1. **`airflow/dags/dbt_inventory.py` — the published provenance no longer
   carries `generated_at`.** It names the manifest by a 12-hex digest of the
   model inventory (`inventory_digest`), which is stable while the model set is
   unchanged and *does* change when a model is added, removed or renamed. The
   timestamp stays on the `Inventory` object and in
   `python dags/dbt_inventory.py --json` for a human who asks "when was this
   built?" — it just is not serialized into the DAG.

   `dags/tests/test_dbt_inventory.py` case 13 pins it: two projects whose
   manifests differ only in `metadata.generated_at` must produce an identical
   description and doc table, and adding a model must change both.

2. **`airflow/dags/airflow_metadata_maintenance.py`** — daily at 03:45
   (`catchup=False`, `max_active_runs=1`), runs
   `dags/tools/prune_metadata_versions.py --apply`. That tool delegates the
   delete to Airflow's own cleaner:

   ```
   airflow db clean -t dag_version --clean-before-timestamp <now - 14d> -y \
       --batch-size 500 --skip-archive --error-on-cleanup-failure
   ```

   `dag_version` is in `airflow db clean`'s table list and its cleanup config
   already encodes the three rules a safe prune needs — this is why the job does
   not hand-write a `DELETE` against a live metadata DB:

   | rule | where it comes from | why |
   |---|---|---|
   | keep the newest version per `dag_id` | `keep_last=True, keep_last_group_by=["dag_id"]` | that is the version a parse reuses |
   | skip a version a task instance references | `skip_if_referenced=[("task_instance", "dag_version_id")]` | `task_instance` FK is `ON DELETE RESTRICT`; a version that ran **is** run history |
   | keep everything inside the window | `--clean-before-timestamp` | 14 days (`DEFAULT_RETENTION_DAYS`), a code change on purpose |

   `serialized_dag` is never deleted directly — it is a child of `dag_version`
   (`ON DELETE CASCADE`), as is `dag_code`. `--skip-archive` keeps the job from
   growing an archive table of rows it exists to remove.

   The tool reports a per-`dag_id` before/after table (versions, pinned,
   eligible), and **re-plans after the delete**: a row still eligible after
   `airflow db clean` reports success exits non-zero rather than passing quietly
   (the two implementations of the rule have diverged).

## What the prune cannot remove (and should not)

A version whose task instances still exist is protected. On a slot that keeps
its run history forever, those versions stay — `airflow db clean -t
task_instance -t dag_run` is a separate retention decision (run history, not
parse noise) and is deliberately **not** part of this job. The practical effect
on a busy slot: the prune removes duplicate serializations of definitions that
never ran, plus everything unpinned older than 14 days.

## Verification on dev/106

```sql
-- one row per dag_id (plus any version a run still pins)
select dag_id, count(*) from serialized_dag group by 1 order by 2 desc;
select dag_id, count(*) from dag_version    group by 1 order by 2 desc;

-- churn is the diagnostic, not the count: same hash repeated = no churn
select dag_id, count(*), count(distinct dag_hash) from serialized_dag
 group by 1 order by 2 desc;
```

```bash
docker exec airflow-worker python /opt/airflow/dags/tests/test_metadata_version_retention.py
docker exec airflow-worker python /opt/airflow/dags/tools/prune_metadata_versions.py   # dry run
docker exec airflow-apiserver airflow dags list | wc -l   # 1 header + one line per dag_id
python3 airflow/dags/tools/check_dag_registry.py --dags-dir /opt/data-lab/airflow/dags --airflow
```

## If `serialized_dag` grows again

Find the DAG whose definition moves per parse and diff two of its rows:

```sql
select dag_id, count(*), count(distinct dag_hash) from serialized_dag
 group by 1 having count(*) > 1 order by 2 desc;
select data::text from serialized_dag
 where dag_id = '<dag>' order by created_at limit 2;
```

Anything wall-clock or build-artifact derived in `description`/`doc_md`
(a timestamp, a manifest generation time, a random id) reproduces this defect.
The prune is a bound, not a fix.
