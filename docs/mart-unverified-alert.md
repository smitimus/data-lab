# An unverified mart layer must say so

Card `t_8136a725`, 2026-10-04. Origin/main `adb4d81`.

## The gap this closes

A dbt test only fires when its **task executes**. When `run_marts` fails,
`dbt_test_marts` becomes `upstream_failed` — it never runs — so the mart layer
is left **unverified** and every test that would have caught a stale catalogue
is silent. That is how `assert_mart_catalogue_is_not_stale` (t_51d9bdb0) came
to sit green-adjacent to a mart layer where 0 of 495 product ids resolved to the
current generation.

The alert could not say so. Measured on CT107 over 14 days, `grocery_dbt`:

```
         task_id         | ok | failed | upstream_failed | total
 dbt_test_staging       |  5 |     46 |               0 |    51
 dbt_test_marts         | 37 |     13 |               1 |    51
 run_marts              | 50 |      1 |               0 |    51
```

`dag_run`: `grocery_dbt` 50 failed / 1 success; `grocery_complete_pipeline`
52 failed / 1 success. So "red for days" is exactly true — and `run_marts` timed
out **once**. `dbt_test_marts` reached a terminal verdict 50 of 51 times.

## The premise correction, stated plainly

The card described a persistent condition. What exists is a **distinction that
was unavailable**, between two states Airflow collapses into one string:

| | `dbt_test_marts` | meaning |
|---|---|---|
| incident | `upstream_failed` | **never ran** — the layer is unverified |
| the other 50 | `success` (37) / `failed` (13) | **ran** — verdict known |

Both produced `reason: task_failure`. On the 13 runs where the test *ran and
failed*, the marts were verified and the verdict was negative — a data finding,
not a trust problem. Reporting that as "marts unverified" would be a false
alarm, so the two are separated rather than collapsed.

## Why the alert module could not do this already

Two things were true, and the first version of this document got the second one
wrong.

Airflow 3.3's `dag.test` path builds the DAG-callback context as a literal
(`airflow/models/dagrun.py::DagRun.execute_dag_callbacks`, whose own docstring
says "Only needed for ``dag.test``"):

```python
context = {"dag": dag, "run_id": self.run_id}
context["reason"] = reason
```

That is **not** the production path. When the scheduler marks a run failed it
hands a `DagCallbackRequest` to the executor's callback sink, and
`airflow-dag-processor` executes it in the supervised child it already forks to
parse DAG files (`airflow/dag_processing/processor.py::_parse_file_entrypoint`
→ `_parse_file` → `_execute_callbacks` → `_execute_dag_callbacks`). When the
request carries `ctx_from_server.last_ti`, that function builds the context from
`RuntimeTaskInstance.get_template_context()` — which **does** contain
`task_instance` and `ti`. Measured on dev/106 2026-12-05 on a real failing run
(delivered message `GGGvbj3hV6GX`): the body carried
`failing task: dbt_test_marts, attempt 1`. So
`pipeline_alerts._task_line` was not dead code, and this document's original
claim that "there is no `task_instance` key" was reading the wrong function.

The read that genuinely does not work there is the **metadata DB through the
ORM** — see the follow-up section at the end. `layer_verdict` now reads the
states through the Task SDK (`ti.get_task_states`, the Execution API call
`ExternalTaskSensor` makes); the ORM is only the offline fallback.

## What ships

`build_message` gains one block, and `build_dag` is untouched, so every DAG in
the deployment inherits it. Three verdicts, all actionable:

| verdict | trigger | says |
|---|---|---|
| `unverified` | a gate is `upstream_failed` / `skipped` / unreached | **the layer was not checked** |
| `test_failed` | a gate is `failed` | the check ran; the verdict was negative |
| `unknown` | the states could not be read | **NOT known to be fine** |

`test_failed` outranks `unverified` when both hold, and the gate set is looked up
by `dag_id` — both changed later, in t_4f1e6e8e; see the follow-up section at the
end for why. The failed gate leads, and the gates it blocked are still named in
`RunVerdict.unverified` and in `lines()`, so leading with the failure does not
swallow them.

### Degradation is loud, never optimistic

An unreadable metadata DB returns `unknown`, never `ok`. A bogus `run_id`
returns an empty map, which is classified `unverified` — so a vanished or
mistyped run **cannot** be reported as healthy. That is the whole property worth
having; a fifth verdict for "empty" would only add a thing to interpret when the
answer is the same: check the `run_id`.

### The alert body, built live from CT107's real metadata DB

Incident run — `manual__2026-10-04T06:03:54`, no stubbing, in
`airflow-dag-processor`:

```
DAG run failed: grocery_dbt
run_id: manual__2026-10-04T06:03:54.146334+00:00
reason: task_failure
layer condition: mart UNVERIFIED — the test task never ran, so this layer was not checked against anything
  mart     dbt_test_marts         upstream_failed
  staging  dbt_test_staging       success
  other    run_marts              failed
  ...
```

The day before — `manual__2026-10-04T00:04:37`, tests ran and failed:

```
layer condition: mart, staging FAILED its own tests — the check ran and the verdict was negative
  mart     dbt_test_marts         failed
  staging  dbt_test_staging       failed
  other    run_marts              success
```

Two bodies, two incidents, previously one string.

## Verification

Numbers below are t_8136a725's (2026-10-04). The suite has since grown the
callback-path cases 9–11, and the "cost of the extra query" line described the
ORM read that turned out not to run in production — see the follow-up for the
current numbers.

| check | result |
|---|---|
| `tests/test_layer_verdict.py` in `airflow-dag-processor` (Airflow 3.3) | **63/63** |
| same suite locally, no Airflow installed | 59/59 (case 9 self-skips) |
| `tests/test_pipeline_alerts.py` vs the patched module | **43/43**, no regression |
| live `explain()` on the incident run, no stub | `unverified unverified=('mart',)` |
| live `explain()` on the test-failure run | `test_failed failed=('mart','staging')` |
| fabricated `run_id` | `unverified`, `is_problem=True` — never `ok` |
| cost of the extra query | 1.0 ms mean over 20 calls |
| body length vs `MESSAGE_MAX_CHARS` | 762 / 3000 — truncation never engaged |
| CT107 `/opt/data-lab` | HEAD `54a8520d`, 0 refs to `layer_verdict` — untouched |

### Three controls, because a suite that only proves "a message was built" pins nothing

- **3a** flips one state (`dbt_test_marts` → `success`) and requires the verdict
  to change to `ok`. A state-blind classifier fails this and passes every other
  assertion in the file.
- **6g** requires the two runs above to produce **different bodies**. A
  hardcoded "UNVERIFIED" line fails it.
- **5c/5d** assert the query is filtered on `dag_id` **and** `run_id`, and on
  *this* run's values. An unfiltered read mixes in other runs' states.

Case **9** pins where a DAG-level callback actually runs against the
**installed** source — the dag processor's supervised parse child, which calls
`block_orm_access()` before the callback, and the runtime context that carries
`ti`/`task_instance`. It also pins the SDK read the fallback arm depends on:
the installed `RuntimeTaskInstance.get_task_states` is still a `staticmethod`
(9j) and its signature still accepts `dag_id` and `run_ids` (9k), so an
Airflow API rename goes red instead of silently restoring `state UNKNOWN`.
The original case 9 read
`airflow.models.dagrun.execute_dag_callbacks` (the `dag.test`-only path) and
drew two false conclusions from it; see the follow-up below.

## Follow-up (t_4f1e6e8e): the gate set is the run's DAG, and the red gate leads

`support_dbt` grew a third layer gate when its dbt project was split per layer
(t_d6241414): freshness → sources → run_staging → `dbt_test_staging` →
run_intermediate → `dbt_test_intermediate` → run_marts → `dbt_test_marts`. The
classifier still held one module-level pair (`dbt_test_marts`, `dbt_test_staging`),
so a support run that failed in `dbt_test_intermediate` was described by the
layer it had blocked, not the layer that went red. Measured by feeding the
classifier the run's real task ids:

```
== intermediate gate failed            (the shipped module, pre-fix)
   verdict=unverified  failed=()  unverified=('mart',)
   headline: mart UNVERIFIED — the test task never ran, so this layer was not checked against anything
     other    dbt_test_intermediate  failed
     other    run_marts              upstream_failed
```

Two changes, because either one alone leaves a false alert:

1. **The gate set is keyed by `dag_id`** (`DAG_GATES` → `grocery_dbt`,
   `support_dbt`; `gates_for()` falls back to the grocery pair for the DAGs that
   own no dbt test task). The obvious fix — adding the intermediate gate to the
   one shared tuple — is the trap: `grocery_dbt` has no such task, so every
   grocery failure would have claimed **"intermediate UNVERIFIED"**. Reproduced
   by doctoring a copy of the dags tree that way: 14 checks red, including a
   grocery alert body whose only layer condition is
   `intermediate UNVERIFIED`.
2. **A gate that RAN and said no now leads** (`test_failed` before
   `unverified`). Adding the gate alone is not enough: the support map also has
   `dbt_test_marts=upstream_failed`, and with `unverified` leading the headline
   would still be `mart UNVERIFIED`. The gates sit in one chain, so a red gate
   leaves every later gate `upstream_failed`; leading with that silence names
   the collateral layer and hides the cause. The blocked layers are still
   reported in `RunVerdict.unverified` and in `lines()`.

What the same recorded map produces now (dev/106's `airflow-dag-processor`,
shipped code, no stub; slot and run-link lines elided):

```
layer condition: intermediate FAILED its own tests — the check ran and the verdict was negative
  mart         dbt_test_marts         upstream_failed
  intermediate dbt_test_intermediate  failed
  staging      dbt_test_staging       success
  other        check_source_freshness success
  other        dbt_test_sources       success
  other        run_intermediate       success
  other        run_marts              upstream_failed
  other        staging.run_staging    success
```

The layer column widened from 8 to 12 characters so `intermediate` stays aligned
with the other rows. A grocery run is unchanged in substance — the incident map
still reads:

```
layer condition: mart UNVERIFIED — the test task never ran, so this layer was not checked against anything
  mart         dbt_test_marts         upstream_failed
  staging      dbt_test_staging       success
  other        check_source_freshness success
  other        dbt_test_snapshots     success
  other        dbt_test_sources       success
  other        record_source_freshness success
  other        run_intermediate       success
  other        run_marts              failed
  other        run_snapshots          success
  other        staging.run_staging    success
```

**The registry is held to the DAG files** (suite case 12), because a per-DAG
tuple can drift exactly like the global one: a registered gate that is not a
task of its DAG, a DAG that owns `dbt_test_*` tasks without declaring its gate
set, and a `dbt_test_*` task that is neither a gate nor a declared non-layer
exception (`dbt_test_sources`, `dbt_test_snapshots`) all fail the suite. Teeth
measured on doctored copies in `airflow-dag-processor`: intermediate gate added
to the grocery set → 14 red; `support_dbt` unregistered → 9 red, including the
pre-fix `mart UNVERIFIED` body; intermediate gate dropped from the support set →
9 red, including `unclassified ['dbt_test_intermediate']`.

| check | result |
|---|---|
| `tests/test_layer_verdict.py` in `airflow-dag-processor` (Airflow 3.3, dev/106) | **116/116** |
| the same suite with no Airflow importable (cases 9–11 skipped) | 86/86 |
| `grocery_dbt` / `support_dbt` gate sets vs the DAG files | 2 and 3 gates, every one a real task; no unclassified `dbt_test_*` |

Scope: `layer_verdict.py` and its suite, plus this document. No DAG, model,
schema, manifest, metric or dashboard changed — `pipeline_alerts` needed no edit
because `explain()` already had the `dag_id`.

## Follow-up (t_d5ddfe9f): the read that worked in a shell and not in a callback

The shipped classifier resolved the right verdicts when called from
`docker exec … python3`, yet **every delivered alert said `state UNKNOWN`** —
including runs whose `task_instance` rows were present the whole time (five
messages on test/107 between 04:08Z and 12:07Z on 2026-12-05).

Cause, measured inside a real DAG-level callback on dev/106 (probe DAG, real
failing run, no stubs):

| observation in the callback process | value |
|---|---|
| `_AIRFLOW_PROCESS_CONTEXT` | `client` (the supervised parse child) |
| raw ORM read of `task_instance` | `RuntimeError: Direct database access via the ORM is not allowed in Airflow 3.0` |
| `layer_verdict.fetch_states(...)` (pre-fix) | `None` → `unknown` |
| `ti.get_task_states(dag_id=…, run_ids=[run])` | `{run: {dbt_test_marts: failed, dbt_test_staging: success, run_marts: upstream_failed}}` |

`WatchedSubprocess._fork_main` calls `block_orm_access()` before running the
DAG-parsing/callback target: it deletes `airflow.settings.Session`, replaces
`settings.configure_orm` with a raiser and rewrites the DSN to
`airflow-db-not-allowed:///`. A `docker exec` interpreter never runs that, which
is exactly why the same module read the same rows fine one process over.

The fix: `layer_verdict.fetch_states` reads through the Task SDK first —
`context["ti"].get_task_states(...)`, or the `RuntimeTaskInstance` staticmethod
when the context has no task instance (the supervisor channel is already open in
that child). The ORM is kept as the offline/fallback reader (a `docker exec`
probe, a unit test with an injected session). `unknown` still means unknown: with
the SDK read failing *and* the ORM blocked the alert says `UNKNOWN`.

Verification of the fix (dev/106, 2026-12-05):

| check | result |
|---|---|
| `tests/test_layer_verdict.py` in `airflow-dag-processor` (Airflow 3.3) | **89/89** |
| case 10: `block_orm_access()` in a child process, alert built there | ORM refused → `None`; SDK read → `test_failed`; body says `FAILED its own tests`; control with no `ti` still says `UNKNOWN` |
| case 9e: the installed `_fork_main` still calls `block_orm_access()` | pinned, so the reason for the SDK read cannot silently disappear |
| case 9j/9k: the installed `RuntimeTaskInstance.get_task_states` | still a `staticmethod` accepting `dag_id`/`run_ids` — the fallback arm's call shape |
| live DAG-level callback, probe DAG with `dbt_test_marts` failing | body carries `mart FAILED its own tests`, no `UNKNOWN` |

## Scope and downstream impact

`pipeline_alerts.py` (one block in `build_message`), plus two new files. **No**
DAG, model, schema, manifest, MetricFlow metric or dashboard change — so no
single-writer window on `grocery_dbt.py` was needed, and there is no downstream
metric or dashboard impact. Staging and marts are untouched.

## Not fixed, and why

- **`DATA_LAB_ALERT_WEBHOOK_URL` was UNSET on CT107 when this shipped.** Measured
  then: `UNSET` in `airflow-dag-processor`, `airflow-scheduler` and
  `airflow-worker`; `compose.yaml:130` ships it as `${...:-}` and `global.env`
  carried the key empty. (Since wired on both slots by t_3f5d9304 — the URL is
  site-local in `global.env` and never committed.) Until then all 50 failed runs
  alerted **nowhere**, and this classifier stayed silent for the same reason.
- **The pre-existing 4 `test_manifest_vs_docs.py` failures** (docs say 40–41
  custom tests, the project has 42) were verified identical on clean
  `origin/main` with my changes stashed — they come from two dbt tests added by
  sibling cards, not from this one. The counts live in protected
  `AGENTS.md`/`README.md` files, so they are left for the owning card.
- **This does not make `run_marts` succeed.** t_d6becfa5 (`90b7f0d`) makes the
  stale-manifest condition fail fast instead of hanging, which turns a 30-minute
  hang into `run_marts=failed` — so this window now arrives *sooner and more
  often*, which is the point: it is now legible.