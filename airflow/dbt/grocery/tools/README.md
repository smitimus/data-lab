# dbt project tools — static checks and build harnesses

These are NOT dbt models and not part of the DAG. They are the checks that
caught the defects `dbt build` alone would have found late, and the harnesses
that reproduce a build without a deployable slot.

Run from the repo root.

## Probes (need a live slot: docker + the EDW)

```bash
# Does every raw_relation_exists()-guarded staging model build the branch its slot
# actually supports? Runs `dbt run --select staging` and classifies each guarded
# model as real or degraded from its compiled SQL.
python3 airflow/dbt/grocery/tools/probe_guarded_real_branches.py \
  --project airflow/dbt/grocery \
  --dbt-project-dir /opt/airflow/dbt/grocery \
  --profiles-dir /opt/airflow/dbt
```

`probe_guarded_real_branches.py` is the only check in this directory that catches a
defect in a guarded model's REAL branch. Every static check here reads the degraded
arm, because that is the arm that spells its columns; the real arm is
`select * from <source>`, so there is nothing to compare textually. The break it
exists for (t_e242247b) was four models that had never compiled their real branch:
flags emitted in the wrong arm, a raw TEXT column compared to `0`, `text - text`, and
a column no route serves. All four are Database Errors — invisible to `dbt parse`
and to `dbt compile` — and they took `run_staging`, every mart and the whole
downstream pipeline down. Two failure modes are reported, because the second is
silent:

| verdict | meaning |
|---|---|
| `FAIL relation exists but the model did not build` | the real branch is broken; dbt run is already red |
| `FAIL relation exists but the DEGRADED branch compiled` | **dbt run is GREEN** and the model is publishing an empty set over a relation that has rows — the coverage loss that hid these defects for weeks |

Both controls were exercised: restoring the pre-fix `stg_inv_suppliers` makes it
report the first, and breaking its guard's probe column (a compile-time false
negative) makes it report the second while `dbt run` stays at PASS=41 ERROR=0.

## Static checks (no database, seconds)

```bash
uv run --with pyyaml python3 airflow/dbt/grocery/tools/check_project_yaml.py
uv run --with pyyaml python3 airflow/dbt/grocery/tools/check_project_shape.py
python3 airflow/dags/tools/check_ingest_registry.py
python3 airflow/dags/tools/check_source_contract.py <data-lab-repo> <rev> <verisim>/grocery/generator/schema.sql [<verisim>/support/generator/schema.sql ...] [--api <verisim>/base/api/main.py]
```

Of the two `pyyaml` checks, only `check_project_yaml.py` reads `AGENTS.md`, and it
reads the repo-root copy: `PROJ.parents[2]` (`PROJ` is `airflow/dbt/grocery`, so
`parents[0]` is `dbt/`, `[1]` `airflow/`, `[2]` the checkout — three levels above
the project). It therefore needs a FULL checkout (`<repo>/AGENTS.md`) plus a
Python with `pyyaml`; `uv run --with pyyaml` supplies the package. It cannot run
in `airflow-worker`: the mount is `/opt/airflow`, so the guard resolves
`/opt/AGENTS.md`, which is absent, and it refuses by design (measured,
t_7e0a01f1). `check_project_shape.py` reads only the project tree (models, YAML,
`packages.yml`) and needs no `AGENTS.md`, so it does run in the worker, whose
Python already has `pyyaml`:

    docker exec -w /opt/airflow/dbt/grocery airflow-worker python3 tools/check_project_shape.py
    # rc 0, FAILURES: 0 (measured, t_7e0a01f1)

A slot's own host `python3` has neither `pyyaml` (`ModuleNotFoundError: No module
named 'yaml'`) nor `uv`, so run both checks from a full checkout on a workstation.

| Tool | What it fails on |
|---|---|
| `check_source_contract.py` | The two-sided verisim/source contract, read from committed bytes: a `SOURCE_RELATIONS` entry whose relation no source `schema.sql` creates (the direction that breaks a load), a `TABLE_CONFIGS` row with no relation, and the source tables nothing ingests. Pass EVERY `schema.sql` — verisim has three (`grocery/`, `support/`, `gas-station/`) and the DAG reads all three, so comparing against `grocery/` alone reports the support and vendor routes as phantom entries. `ast`-parses the registry, never regexes it: a regex over the DAG file also matches data-lab's own dbt tables, which once produced six phantom "source relations". It REPORTS both directions and always exits 0 — gate on the reported count, not the exit code. `control.*` is listed, never flagged. Add `--api <verisim>/base/api/main.py` for the **routes** half: a relation can be in every `schema.sql` and still answer HTTP 404, because verisim exposes relations under `@app.get` decorators and nothing binds them to a table. That gap reached production as a 2-hour stalled sensor (t_28b047b8), so it is worth running the flag. Note that `schema.sql` presence is NOT servability, and that verisim declares industry routes under two spellings (`/{industry}/hr/locations` and `/grocery/pos/departments`, both on `main`) — the check matches the union, because comparing raw strings reports all 41 registry entries absent and normalising to the parameterised form alone reports 28. |
| `check_project_yaml.py` | YAML that does not parse; a column declaring BOTH `tests` and `data_tests` (dbt rejects it at parse, and a YAML parse cannot see it); a source-level test on a relation that does not exist on the slot; the lost-sales invariants missing from the staging model |
| `check_project_shape.py` | A model file with no YAML entry, a YAML entry with no model file, a `ref()` to an undeclared model, a `dbt_utils` test reference (not in `packages.yml`), and the empty-set fallback of a guarded staging model exposing post-`renamed` column names instead of the raw ones |
| `check_ingest_registry.py` | The ingest registry's parse-time invariants: a task missing from `SOURCE_RELATIONS`, a `REFERENCING_ROUTES` edge naming an undeclared route, a reach registration without a source insert clock, a composite `pk_col` whose keys do not render distinctly, a window whose bound names do not match the route's own, and — since t_40202f8f — the customer dimension's read order, its payload flag, and the ordering of that flag's check against the `full` branch's TRUNCATE |

### Ingest-side controls for the customer dimension (t_40202f8f)

The payload-flag guard is the ingest's half of the card, and it has the same
problem as the dbt tests: on a slot whose source predates the card there is no
absence to refuse, so only one branch is ever exercised.

```bash
# live, against the real source API: the flag is read, a present relation does
# not raise, a flagless route does not raise, an unflagged route costs no
# request, and a False flag refuses with the supported fix named
docker cp airflow/dbt/grocery/tools/check_payload_flag_is_live.py <slot>:/tmp/
docker exec airflow-worker python3 /tmp/check_payload_flag_is_live.py

# run ONE ingest task's real load path without the scheduler — same code the DAG
# runs, including the flag probe, paging and reconciliation. Does NOT hold the
# DAG-level single-writer lock, so never while a grocery_ingest_api run is live.
docker cp airflow/dbt/grocery/tools/ingest_one_table.py <slot>:/tmp/
docker exec airflow-worker python3 /tmp/ingest_one_table.py pos_customers
```

The second one is how the 4,127-row load was measured on CT107:
`reconciliation ok — 4127 distinct rows landed vs 4127 advertised`.

### dbt-side controls (t_40202f8f)

Two more, because the customer tests are **vacuous by design** on a slot whose
source predates the card — `pos.customers` only exists on a data dir bootstrapped
from a post-card image. A vacuous test proves nothing, so each needs a control
that shows it can fail. (CT106 still predates the card; CT107 gained the
dimension mid-session on 2026-10-04, which is how the real-branch defects below
were found at all.)

```bash
# static: the degraded branch spells every column `renamed` forwards, and the
# probe model's two branches both define customer_id with a TYPED null
python3 airflow/dbt/grocery/tools/check_customer_branch_shape.py

# live (needs the EDW): builds the defect each test exists to catch in scratch
# `ctl_*` relations, re-points `ref()` at them, and requires each case to return
# exactly the `failure_kind` SET it declares (a non-empty result is not enough —
# one arm firing while another silently matched nothing is the t_4e95e354 defect)
docker cp airflow/dbt/grocery/tools/check_customer_tests_are_live.py <slot>:/tmp/
docker exec airflow-worker python3 /tmp/check_customer_tests_are_live.py
```

The `/tmp` copy has no repo above it, so the control resolves the test sources
from the container mount (`/opt/airflow/dbt/grocery/tests`, override with
`DBT_PROJECT_DIR`) instead of from its own path. Run it from the repo and the
repo's own `tests/` wins; set `TESTS_DIR` to point it anywhere else. It prints
the directory it read on the first line, so the source is never implicit.

The live control drops and recreates its own `ctl_*` tables and touches nothing
else in the warehouse.

One more, and it exists because of a build this card actually broke:

```bash
python3 airflow/dbt/grocery/tools/check_inlist_comment_hazards.py
```

A `--` comment inside a parenthesised region is emitted into the compiled SQL.
That is harmless until the comment contains both a backtick-quoted phrase and an
apostrophe: dbt renders the apostrophe as a quote, the backtick string closes
early, and the rest of the comment leaks in as a fragment — measured on CT107,
where `-- check_project_yaml.py's note ...` compiled to a line beginning `#` and
the build failed with `syntax error at or near "and"`. **A pre-card slot never
compiles the affected branch**, so the whole class is invisible until the source
gains the dimension. Prose in this repo uses apostrophes freely above CTEs, which
is safe; only comments between selected columns are at risk.

**Why these exist rather than relying on `dbt build`:** every defect they catch
was invisible to a YAML parse and to the documentation contract, and three of
them (`column_list` vs `columns`, `tests`+`data_tests`, the fallback's alias
list) only surfaced by running the build. They are cheap, they name the
misconception, and they fail before a deploy.

## Build harnesses (need a slot)

Both build the project against a throwaway database seeded from the live raw
SCHEMA, and both are meant to be run on the **test** slot, never the dev slot —
the dev slot's `/opt/data-lab` is single-writer.

```bash
# the working tree
sh airflow/dbt/grocery/tools/build_against_live_schema.sh

# unmodified main, same fixture — the baseline to diff against
sh airflow/dbt/grocery/tools/build_baseline_main.sh

# then compare, which is the actual question:
docker cp airflow/dbt/grocery/tools/diff_build_results.py <slot>:/tmp/
docker exec airflow-worker python /tmp/diff_build_results.py \
    /tmp/dbtci-base/grocery/target/run_results.json \
    /tmp/dbtci/grocery/target/run_results.json
```

`diff_build_results.py` exits non-zero if the change introduced any failure.
That is the gate worth running: "0 new failures" is a claim you can check, and a
raw `ERROR=` count is not (the count includes the 7 row-count bands the empty
fixture always fails).

With a schema-only fixture, expect 8 pre-existing failures on any tree:
7 `expect_table_row_count_to_be_between` bands (0 rows) and
`stg_pos_combo_deals` (needs `raw_pos.combo_deals.is_active`, which a source
older than t_27c2dcf7 does not serve). Baseline first, diff second.

## Measurement SQL

`rebaseline_prechange.sql` / `rebaseline_semantics.sql` are the queries that
measured the pre-t_959cd040 EDW for the quantity-semantics re-baseline: how many
store-SKU rows sat at zero while still selling, what the fill rate and cover
figures looked like before, and which assertions move versus which do not. Run
against the test slot's live `grocery` database.