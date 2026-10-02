# dbt project tools — static checks and build harnesses

These are NOT dbt models and not part of the DAG. They are the checks that
caught the defects `dbt build` alone would have found late, and the harnesses
that reproduce a build without a deployable slot.

Run from the repo root.

## Static checks (no database, seconds)

```bash
uv run --with pyyaml python3 airflow/dbt/grocery/tools/check_project_yaml.py
uv run --with pyyaml python3 airflow/dbt/grocery/tools/check_project_shape.py
python3 airflow/dags/tools/check_ingest_registry.py
```

| Tool | What it fails on |
|---|---|
| `check_project_yaml.py` | YAML that does not parse; a column declaring BOTH `tests` and `data_tests` (dbt rejects it at parse, and a YAML parse cannot see it); a source-level test on a relation that does not exist on the slot; the lost-sales invariants missing from the staging model |
| `check_project_shape.py` | A model file with no YAML entry, a YAML entry with no model file, a `ref()` to an undeclared model, a `dbt_utils` test reference (not in `packages.yml`), and the empty-set fallback of a guarded staging model exposing post-`renamed` column names instead of the raw ones |
| `check_ingest_registry.py` | The ingest registry's parse-time invariants: a task missing from `SOURCE_RELATIONS`, a `REFERENCING_ROUTES` edge naming an undeclared route, a reach registration without a source insert clock, a composite `pk_col` whose keys do not render distinctly, a window whose bound names do not match the route's own |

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