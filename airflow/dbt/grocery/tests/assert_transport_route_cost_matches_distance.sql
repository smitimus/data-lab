-- Contract (t_dbc7656c): route_cost IS distance_miles × the configured rate.
--
-- Why a test and not a comment. b18088e replaced stg_transport_loads'
-- `distance_miles::numeric` with a literal `null::numeric`. A NULL expression is a
-- perfectly valid column expression, so the model compiled, the build stayed green,
-- and the marts published 100 % NULL cost columns for weeks. The two halves of that
-- failure need two guards:
--
--   * the NULL half  → `not_null` on stg_transport_loads.distance_miles and on
--     int_transport_enriched.route_cost (below, marts.yml);
--   * the RATE half  → this test. A hardcoded rate here, a formula edit, or a var
--     change that reaches distance_miles but not route_cost (or the reverse) shows
--     up as rows instead of silently changing every transport cost.
--
-- NULL-aware on purpose: `is distinct from` treats (NULL, NULL) as equal, so a load
-- carrying no distance is not reported as a rate drift — that shape belongs to the
-- not_null tests, which is exactly the case this comparison cannot see. Both are
-- needed; neither replaces the other.
--
-- Tagged post_marts (AGENTS.md). It refs a model outside the `staging` path
-- selector, and `dbt_test_staging` is what the DAG runs for the staging layer — an
-- untagged singular test would sit in NO DAG selection and only run under a
-- hand-typed `dbt build`, which is the "98 tests that never ran" gap t_77692c68
-- closed for source-level tests. `dbt_test_marts` selects `marts tag:post_marts`,
-- and it runs after run_marts, so the intermediate table it reads is never stale.
{{ config(severity='error', tags=['post_marts']) }}

{% set rate = var('transport_cost_per_mile', 1.85) %}

select
    load_id,
    distance_miles,
    route_cost,
    round(distance_miles * {{ rate }}, 2) as expected_route_cost
from {{ ref('int_transport_enriched') }}
where route_cost is distinct from round(distance_miles * {{ rate }}, 2)
