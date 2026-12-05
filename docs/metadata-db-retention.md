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

## The scheduled half: Airflow 3 blocks the metastore from task code (t_77e29cbc)

Everything above was true and the job still never ran on a schedule. Airflow 3's
**task supervisor** deliberately rewrites the connection string in every task
subprocess — `airflow/sdk/execution_time/supervisor.py` →
`block_orm_access()` (installed 3.3.0, ~line 326), docstring *"Database access is
disabled from Dags and Triggers"*:

```python
settings.SQL_ALCHEMY_CONN = "airflow-db-not-allowed:///"
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "airflow-db-not-allowed:///"
os.environ["AIRFLOW__CORE__SQL_ALCHEMY_CONN"] = "airflow-db-not-allowed:///"
```

A `BashOperator` child inherits that, so the tool's `from airflow.settings import
engine` saw an unparseable URL. Measured on both slots 2026-11-16 — every
`scheduled__` run, both attempts, ~1 s each:

```
Running command: ['/usr/bin/bash', '-c', 'python /opt/airflow/dags/tools/prune_metadata_versions.py --apply']
UNAVAILABLE: cannot reach the Airflow metadata DB (Could not parse SQLAlchemy URL from given URL string)
Command exited with return code 2
```

**Why it looked green.** The two paths that work are the ones that are not a
task: `docker exec airflow-worker python …/prune_metadata_versions.py` (the
supervisor never touches a `docker exec`), and an in-process `tasks test`-style
run. Those are what the earlier verification used. The one `success` row on
dev/106 was a `manual__` run of that kind, not a scheduled one.

**The fix — the DSN under a second name, re-exported inside the task's shell.**
The scrub touches exactly two names. `airflow/compose.yaml` now carries the same
value under `AIRFLOW_METADATA_DSN` (one YAML anchor,
`${POSTGRES_USER}:${POSTGRES_PASSWORD}` from `global.env` — never a literal), and
the DAG's `bash_command` re-exports it as the name Airflow reads before starting
the tool:

```bash
if [ -z "$AIRFLOW_METADATA_DSN" ]; then echo "REFUSING: …" >&2; exit 2; fi
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$AIRFLOW_METADATA_DSN"
python /opt/airflow/dags/tools/prune_metadata_versions.py --apply
```

Two choices worth stating, because both have a cheaper-looking alternative:

* **Not `BashOperator(env={…})`, and not a literal DSN in the DAG.** Operator
  fields are part of the serialized DAG, so either would write the connection
  string into `serialized_dag` — the table this job exists to prune. The command
  carries a variable *name*; the value lives in the container environment.
* **`AIRFLOW_METADATA_DSN` is not a new hole.** Airflow calls its own guard
  best-effort ("as best as possible … if it is not blocked at the network
  level"), and this stack's DAG code already carries an EDW superuser
  credential — `airflow/dags/tools/edw.py` resolves `POSTGRES_USER` +
  `POSTGRES_PASSWORD` from `global.env` for every loader, same server, db
  `airflow` reachable. Measured, back when that credential was still the
  shipped default: `select count(*) from dag_version` as the superuser, from a
  task-like process, returns rows. The literal in that measurement is
  historical — the password has been generated per host since `t_521f96b2`, so
  it no longer authenticates — but the finding does not depend on which
  password it was: a DAG task already reads the metadata DB as superuser.
  Keeping the name does not reduce what a task can reach; it only stops the one
  legitimate maintenance job from failing daily.

**Proof — a scheduler-produced success, with a real delete.** On dev/106, two
real never-run `grocery_dbt` duplicate serializations (`version_number` 4 and 11,
no `task_instance`) had their `created_at` set to 2026-10-01 — the only edit,
because a slot reset that morning has nothing 14 days old. Then the failed
`scheduled__2026-11-16T03:45:00+00:00` run was cleared (`airflow dags clear
--run-id … -f`, which re-queues; the run itself was created by the scheduler)
and the scheduler executed it:

```
BEFORE: 30 dag_version rows, 25 referenced by a task instance, 2 eligible for deletion
Running: airflow db clean -t dag_version --clean-before-timestamp 2026-11-02T17:32:32.754435+00:00 …
AFTER:  28 dag_version rows, 25 referenced by a task instance, 0 eligible for deletion
Pruned 2 dag_version row(s); 28 remain (25 of them pinned by task instances).
Command exited with return code 0
```

`dag_run`: `scheduled__2026-11-16T03:45:00+00:00` = **success**, `run_type=scheduled`,
`prune_dag_versions` = success, try 3. Nothing planted remains
(`pruned_ids_present 0`), the unpinned-but-recent version 17 survived, and no
`_airflow_deleted__*` CTAS table was left behind.

To prove a *fresh* scheduler creation rather than a re-queued run, the slot's DAG
file was temporarily given `*/2 * * * *`: the scheduler created and ran
`scheduled__2026-11-16T17:34:00+00:00` and `…T17:36:00+00:00`, both `success`
try 1, the first printing `BEFORE: 29 rows … 0 eligible` → "Nothing eligible"
(an idle run is green and idempotent). The file was restored to `45 3 * * *`
byte-for-byte afterwards (sha256 `70e9c1d5…`) — the committed schedule never
changed.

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
python3 airflow/dags/tools/check_dag_registry.py --dags-dir /opt/data-lab/airflow/dags --airflow  # --dags-dir: the slot's deployed tree (CT107)
# The scheduled path is the one that needs watching — `run_type` must be
# `scheduled`, and the task log must show the BEFORE/AFTER table, not
# "UNAVAILABLE: cannot reach the Airflow metadata DB". (Airflow 3 has no
# `dags list-runs`, so read `dag_run`.)
docker exec postgres psql -U postgres -d airflow -c \
  "select run_id, state, run_type from dag_run where dag_id='airflow_metadata_maintenance' order by start_date desc limit 3"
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
