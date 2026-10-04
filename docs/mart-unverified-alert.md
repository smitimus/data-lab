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

Airflow 3.3 builds the DAG-callback context as a literal
(`airflow/models/dagrun.py::execute_dag_callbacks`):

```python
context = {"dag": dag, "run_id": self.run_id}
context["reason"] = reason
```

**There is no `task_instance` key**, and `produce_dag_callback` documents the
minimal context as exactly `(dag, run_id, reason)`. But
`pipeline_alerts._task_line` read `context.get("task_instance")` and
`tests/test_pipeline_alerts.py` **stubbed that key** — so the shipped
"the message names the failing task" assertion passed against a context Airflow
never sends. That line was dead code in production, which is why no alert could
distinguish a build failure from a test failure.

`layer_verdict` (new, `airflow/dags/layer_verdict.py`) fetches the states
itself, via Airflow's own session — no second connection string, no duplicated
credential, no read that can disagree with the run being reported. Measured cost:
**1.0 ms** per call, inside a callback that already does an HTTP POST.

## What ships

`build_message` gains one block, and `build_dag` is untouched, so every DAG in
the deployment inherits it. Three verdicts, all actionable:

| verdict | trigger | says |
|---|---|---|
| `unverified` | a gate is `upstream_failed` / `skipped` / unreached | **the layer was not checked** |
| `test_failed` | a gate is `failed` | the check ran; the verdict was negative |
| `unknown` | the states could not be read | **NOT known to be fine** |

`unverified` outranks `test_failed` when both hold: a layer with no verdict at
all is the more dangerous of the two. The failed gate is still named in
`RunVerdict.failed` and in `lines()`, so leading with the first does not swallow
the second.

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

Case **9** pins the Airflow context literal against the **installed** source
rather than a stub, so if a future Airflow starts supplying `task_instance` the
test says so instead of the two code paths silently disagreeing.

## Scope and downstream impact

`pipeline_alerts.py` (one block in `build_message`), plus two new files. **No**
DAG, model, schema, manifest, MetricFlow metric or dashboard change — so no
single-writer window on `grocery_dbt.py` was needed, and there is no downstream
metric or dashboard impact. Staging and marts are untouched.

## Not fixed, and why

- **`DATA_LAB_ALERT_WEBHOOK_URL` is UNSET on CT107.** Measured: `UNSET` in
  `airflow-dag-processor`, `airflow-scheduler` and `airflow-worker`;
  `compose.yaml:130` ships it as `${...:-}` and `global.env` carries the key
  empty. All 50 failed runs therefore alerted **nowhere**, and this classifier
  will stay silent until an operator sets it. That is an ops/infra step, not a
  code change, and it is not routed around.
- **The pre-existing 4 `test_manifest_vs_docs.py` failures** (docs say 40–41
  custom tests, the project has 42) were verified identical on clean
  `origin/main` with my changes stashed — they come from two dbt tests added by
  sibling cards, not from this one. The counts live in protected
  `AGENTS.md`/`README.md` files, so they are left for the owning card.
- **This does not make `run_marts` succeed.** t_d6becfa5 (`90b7f0d`) makes the
  stale-manifest condition fail fast instead of hanging, which turns a 30-minute
  hang into `run_marts=failed` — so this window now arrives *sooner and more
  often*, which is the point: it is now legible.