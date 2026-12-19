{{ config(severity='warn', tags=['post_marts']) }}
-- depends_on: {{ ref('mart_source_freshness') }}
--
-- post_marts: reads `mart_source_freshness`, a mart built by run_marts, so it
-- must run AFTER run_marts. Every pre-mart test step excludes the tag and
-- dbt_test_marts selects `marts tag:post_marts` (AGENTS.md, Testing);
-- untagged, the only thing that reached it was eager indirect selection
-- through the `marts` selector, so no step contract said when it may run.
--
-- Are the sources dbt DECLARED actually PRESENT on THIS slot? (t_3104b5bb)
--
-- WHY THIS IS A SEPARATE FILE AND NOT CHECK 3 OF THE COVERAGE TEST. The two
-- halves have different severities and a singular test carries exactly one:
--
--   assert_source_freshness_covers_declared_sources   severity error
--     The declared set and the recorded set must MATCH. Any drift is a defect in
--     this repo — a source added to sources.yml and never observed, or observed
--     and never declared. Both mean the health surface is lying about coverage.
--
--   THIS FILE                                      severity warn
--     Every source the freshness mart MEASURES (declared with freshness
--     thresholds — the six raw_inv vendor relations with `freshness: null` are
--     not rows of the mart, see freshness_source_union) EXISTS as a relation on
--     this slot. That is a
--     property of the SLOT, not of this repo: a slot whose verisim image lags
--     `sources.yml` legitimately holds fewer relations, and the freshness mart
--     is explicitly built to report that rather than fail on it.
--
-- Folding this into the error-severity test would make every lagging slot's
-- `dbt build` red — and the only way to turn that green would be to stop
-- declaring the sources, which is the make-it-green move this project has
-- already ruled out (the sources are in the contract; the marts expect them).
-- At warn severity the fact is still delivered — the test fails, and says which
-- relations are missing — without conflating "expected on a behind slot" with
-- "this pipeline is broken".
--
-- WHAT IT WAS CATCHING BEFORE IT EXISTED. `assert_source_freshness_covers…`
-- could not see this at all, and that gap is why the defect survived the
-- coverage gate. A source that is declared, recorded, and absent satisfies the
-- coverage check: the row IS there, carrying a NULL stamp and
-- `relation_available = false`. Coverage passes, the mart is correct, and
-- `dbt run` is simultaneously ERRORing on
--
--     relation "raw_inv.dsd_deliveries" does not exist
--
-- "recorded" and "measured" are different properties, and only this test
-- separates them.
--
-- Measured 2026-10-04: CT107 declares 41 and holds 35 (6 absent, all verisim
-- vendor tables — t_7e0a5412). CT106 declares 34 and holds ZERO, so on that
-- slot every row of this test is expected output.
--
-- WHY THE `depends_on` HINT IS NOT OPTIONAL. Every `ref()` below sits inside the
-- conditional that guards the empty-graph render pass, and dbt cannot infer a
-- dependency through a conditional — it refuses to run the test at all with
-- "dbt was unable to infer all dependencies". The hint states the edge the
-- conditional hides.
--
-- (The delimiters of that conditional are spelled out in words rather than
-- written literally, because Jinja renders inside SQL comments too: writing them
-- here unbalances the block this comment sits in, and dbt fails the whole
-- project with "Unexpected end of template".)

{% if graph.sources | length > 0 %}

with latest as (

    select
        source_name,
        table_name,
        relation_available
    from {{ ref('mart_source_freshness') }}
    where observed_at = (
        select max(observed_at) from {{ ref('mart_source_freshness') }}
    )

)

select
    'declared in sources.yml but ABSENT from this slot: '
        || l.source_name || '.' || l.table_name
        || ' — mart_source_freshness recorded it as relation_available = false. '
        || 'This slot has no such relation; its verisim image most likely '
        || 'predates the source. The freshness mart now degrades to a NULL '
        || 'stamp instead of erroring, so this is a SLOT-SHAPE report, not a '
        || 'pipeline failure — but nothing is loading this table, and no '
        || 'freshness verdict about it is real.'
    as failure_reason
from latest l
where l.relation_available = false

{% else %}
-- graph not populated on this render pass; nothing to assert.
select
    cast(null as text) as failure_reason
where false
{% endif %}