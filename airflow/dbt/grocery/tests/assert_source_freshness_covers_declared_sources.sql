{{ config(severity='error', tags=['post_marts']) }}
-- depends_on: {{ ref('mart_source_freshness') }}
--
-- post_marts: reads `mart_source_freshness`, a mart built by run_marts, so it
-- must run AFTER run_marts. Every pre-mart test step excludes the tag and
-- dbt_test_marts selects `marts tag:post_marts` (AGENTS.md, Testing);
-- untagged, the only thing that reached it was eager indirect selection
-- through the `marts` selector, so no step contract said when it may run.
--
-- Per-observation grain + live source coverage (t_ff8b1f28).
--
-- Two things a generic test cannot check on this model, so they live here:
--
--   1. (source_name, table_name) is unique WITHIN one observed_at, not across
--      the whole table. The history is the point of this model: a table that
--      goes stale and then recovers is recorded twice on purpose, and so is
--      every table after a re-load. `expect_compound_columns_to_be_unique`
--      groups by the columns alone and would flag the second observation of a
--      table as an error.
--
--   2. The latest observation must cover EVERY declared source that CARRIES
--      FRESHNESS THRESHOLDS — the set `dbt source freshness` itself judges.
--      Compared against the live `graph.sources`, deliberately not a hardcoded
--      count: CT107's checkout declares 32 source tables while the repo
--      declares 34 (raw_inv.sku_demand_daily and raw_inv.stockout_events from
--      t_165a6530, which CT107 had not taken), so a fixed number would fail a
--      healthy slot for being merely behind. Reading the graph also means a
--      table added to sources.yml starts being checked without anyone editing
--      this file.
--
--      The filter is `config.freshness` is truthy, the same predicate
--      `freshness_source_union` applies, because a source with `freshness: null`
--      is deliberately outside the freshness gate on main: 1b4a41d set it on the
--      six raw_inv vendor relations so `dbt source freshness` agrees with the
--      readiness gate about relations an older verisim image does not have.
--      Measured 2026-12-15: 41 declared / 35 with thresholds / 6 null. Without
--      the filter this test would demand rows the mart deliberately does not
--      emit; with it, the declared set and the recorded set are the same 35.
--
-- Why 2 matters more than it looks: a freshness table that silently covers
-- fewer sources than exist is UNDER-reporting, and under-reporting on a health
-- surface reads as "all clear". That is the failure mode the macro's
-- execution-time guard and this test exist to make impossible.
--
-- WHY THE `depends_on` HINT IS NOT OPTIONAL. Every `ref()` below sits inside
-- the conditional that guards the empty-graph render pass, and dbt cannot infer
-- a dependency through a conditional — it refuses to run the test at all with
-- "dbt was unable to infer all dependencies" (hit on CT107, 2026-10-04, before
-- the hint was added). The hint states the edge the conditional hides. Without
-- it this test is not a test that fails; it is a test that cannot start, which
-- would have left the coverage check looking present and never once exercised.
--
-- (The delimiters of that conditional are spelled out in words rather than
-- written literally, because Jinja renders inside SQL comments too: writing them
-- here unbalances the block this comment sits in, and dbt fails the whole
-- project with "Unexpected end of template". Seen on CT107, same run.)
--
-- The `else` branch exists for the same reason `freshness_source_union` does
-- not raise at render time: dbt's first render pass has not populated
-- `graph.sources`, and that pass is discarded. Selecting nothing there keeps a
-- healthy project from failing on a pass whose output is thrown away.

{% if graph.sources | length > 0 %}

with declared as (

    -- A literal VALUES list, built in Jinja. Deliberately NOT the idiomatic
    -- unnest of a Jinja-built list: dbt's Jinja sandbox has the `array` filter
    -- REMOVED, so that form cannot compile here at all ("No filter named
    -- 'array' found", hit on CT107 2026-10-04). A VALUES list needs no filter.
    --
    -- (Note for whoever edits this next: writing that filter's name literally
    -- inside THIS comment reintroduces the very error it describes. Jinja
    -- renders inside SQL comments — see the note above the conditional.)
    --
    -- Only sources WITH freshness thresholds: the same predicate
    -- `freshness_source_union` applies (see the header). The six raw_inv vendor
    -- relations declare `freshness: null` on main (1b4a41d) and are not rows of
    -- the freshness mart, so they are not "missing" from it either.
    {% set declared_pairs = [] %}
    {% for key in (graph.sources | sort) %}
        {% set src = graph.sources[key] %}
        {% if src.config.get('freshness') %}
            {% do declared_pairs.append(src.source_name ~ '.' ~ src.name) %}
        {% endif %}
    {% endfor %}
    select * from (values
        {% for pair in declared_pairs %}
        ('{{ pair }}'){{ "," if not loop.last }}
        {% endfor %}
    ) as declared_pairs (source_table)

),

recorded as (

    select
        source_name || '.' || table_name as source_table
    from {{ ref('mart_source_freshness') }}
    where observed_at = (
        select max(observed_at) from {{ ref('mart_source_freshness') }}
    )

),

-- (1) one row per source table within the latest observation
duplicated as (

    select
        source_name || '.' || table_name as source_table,
        count(*) as n_observations
    from {{ ref('mart_source_freshness') }}
    where observed_at = (
        select max(observed_at) from {{ ref('mart_source_freshness') }}
    )
    group by 1
    having count(*) > 1

)

select
    'observed more than once in the same freshness run: ' || d.source_table
        || ' (' || d.n_observations || ' rows at one observed_at)'
    as failure_reason
from duplicated d

union all

-- (2a) declared but not measured — the under-reporting direction, which a
-- dashboard reads as "this source is fine"
select
    'declared in sources.yml but absent from the latest freshness observation: '
        || d.source_table || ' — the health dashboard would not report on it'
    as failure_reason
from declared d
left join recorded r on r.source_table = d.source_table
where r.source_table is null

union all

-- (2b) measured but not declared — it has no thresholds, so `is_fresh` /
-- `is_error` are NULL for it and it cannot be judged
select
    'present in the latest freshness observation but not declared in '
        || 'sources.yml: ' || r.source_table
        || ' — it has no freshness thresholds to judge it against'
    as failure_reason
from recorded r
left join declared d on d.source_table = r.source_table
where d.source_table is null

{% else %}
-- graph not populated on this render pass; nothing to assert.
select
    cast(null as text) as failure_reason
where false
{% endif %}