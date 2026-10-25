-- Credit claims against vendors (verisim t_57b1a1ab).
-- Grain: one row per credit_memo_id. `short_ship_id` is UNIQUE at the source, so
-- at most one memo claims any given short line.
--
-- WHY THE LIFECYCLE IS A COLUMN AND NOT A SET OF ROWS. `memo_status` runs
-- open -> submitted -> paid | rejected, plus `expired` when the vendor's claim
-- window closed before anyone filed and `written_off` when the store decided the
-- paperwork was not worth it. Before this card a vendor who never paid was
-- indistinguishable from a vendor who was never owed: the short pick was dropped
-- from the receipt (see stg_inv_short_ship_events) and no claim was ever raised.
--
-- AN UNRESOLVED CLAIM IS A FINDING, NOT A MISSING VALUE. That distinction drives
-- every decision in this model:
--   * `resolved_dt` is NULL on an open/submitted memo and that is CORRECT. It is
--     never coalesced to a sentinel date — a fake resolution date would make
--     avg_days_to_pay a lie and would put an expired memo into "resolved".
--   * `is_resolved` / `is_paid` are explicit booleans so a consumer filters on a
--     fact instead of re-deriving the status vocabulary.
--   * `days_to_resolve` is NULL unless BOTH submitted_dt and resolved_dt exist.
--     AVG() in Postgres ignores NULLs, so an unresolved claim cannot flatter an
--     average days-to-pay — which is the failure mode a `coalesce(resolved_dt,
--     now())` would introduce.
--   * `days_to_submit` is the store's own delay and is computed against the claim
--     DEADLINE, not against the resolution: a memo filed late still took time to
--     file, and that is the store's inefficiency, not the vendor's.
--
-- RECOVERABILITY BY REASON — the reason mix is what makes a vendor recoverable.
-- A `warehouse_shortage` is the vendor's problem and is usually credited; a
-- `quality_reject` is OUR problem and is usually written off. `recoverable_value`
-- below splits the money by exactly that line, so "what did we actually get back"
-- is answerable without re-deriving the policy from prose.
--
-- TIMELINE CONSTRAINTS (source CHECKs, mirrored in the singular test
-- assert_credit_memo_timeline_is_coherent.sql — SEMA-20 / SEMA-21):
--   * `submitted_dt::date <= claim_deadline` — a claim past the vendor's window
--     cannot be filed, which is how `expired` arises.
--   * `resolved_dt >= submitted_dt` — a memo cannot be paid before it was sent.
--   * `expired` / `written_off` carry NO submitted_dt and NO resolved_dt: those
--     are settled by NOT paying, so they must not also claim a vendor resolution.
--     `settled_without_payment` flags that pair explicitly.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the full argument (HTTP 404 on dev 106 and
-- test 107, measured 2026-10-04). Empty means the slot's source predates the
-- card, NOT "no claims are outstanding": an absent memo table read as "nothing
-- unresolved" reports a perfect claims book and hides every finding this card
-- exists to surface.

{% set relation_exists = raw_relation_exists('raw_inv', 'supplier_credit_memos', 'credit_memo_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'supplier_credit_memos') }}

    {% else %}

    select null::text   as credit_memo_id,
           null::text   as credit_memo_number,
           null::text   as short_ship_id,
           null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as product_id,
           null::text   as product_name,
           null::text   as category,
           null::text   as location_id,
           null::text   as location_name,
           null::numeric as credit_quantity,
           null::numeric as unit_cost,
           null::numeric as credit_amount,
           null::text   as short_reason,
           null::text   as memo_status,
           null::date   as claim_deadline,
           null::timestamptz as submitted_dt,
           null::timestamptz as resolved_dt,
           null::text   as resolved_by,
           null::text   as rejection_reason,
           null::text   as scenario_tag,
           null::text   as created_at,
           null::text   as updated_at,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT, as in every other inv staging model: the raw landzone holds TEXT
-- because grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload.
--
-- `supplier_name` / `product_name` / `category` / `location_name` are display copies
-- joined in by the route, not columns of inv.supplier_credit_memos.
--
-- `created_at` / `updated_at` ARE served here and are the source's insert/update
-- clocks. Note the route's `start_date` / `end_date` filters read
-- `created_at::date`, not any business date — there is no business date on a memo
-- other than `claim_deadline`, which is a DEADLINE rather than the day the claim
-- arose. So the ingest windows this table on `created_at`, and
-- `claim_created_date` below is the column a mart groups by.
--
-- ONE RESIDUAL WORTH KNOWING ABOUT, because it bounds what a claims-aging report
-- can claim. The insert clock is exact for ARRIVAL but not for MUTATION: a memo
-- moves open -> submitted -> paid / rejected after it is written, and the ingest
-- fetches each memo once on the run that sees it born. So `memo_status` in raw can
-- lag the source, and a mart built on it is a report on claims AS FILED. The
-- durable fix is watermarking on the served `updated_at`, the same AS_OF_ROUTES
-- shape online_orders already declares for its status clock; it needs
-- `updated_after`/`updated_before` bound params the route does not accept today.
-- Do not read a stale `memo_status` as a source defect — check the ingest first.
renamed as (
    select
        credit_memo_id,
        credit_memo_number,
        short_ship_id,
        supplier_id,
        product_id,
        location_id,
        supplier_name,
        product_name,
        category,
        location_name,
        credit_quantity::numeric                 as credit_quantity,
        unit_cost::numeric(10,4)                 as unit_cost,
        credit_amount::numeric(12,2)             as credit_amount,
        short_reason,
        memo_status,
        -- ::date, because the degraded arm above declares `null::date` and the raw
        -- landzone holds TEXT. Left bare, the two branches publish different types
        -- for the same column and `assert_credit_memo_timeline_is_coherent` dies on
        -- `date > text` (measured on CT107, t_06cd2ec6).
        claim_deadline::date                     as claim_deadline,
        submitted_dt::timestamptz                as submitted_dt,
        resolved_dt::timestamptz                 as resolved_dt,
        resolved_by,
        rejection_reason,
        scenario_tag,
        created_at::timestamptz                 as created_at,
        updated_at::timestamptz                 as updated_at,
        -- CAST ON THE OPERAND, EVERY TIME (t_06cd2ec6). Postgres does not expose a
        -- SELECT-list alias to a SIBLING expression, so `claim_deadline` here is the
        -- raw landzone's TEXT column, not the `claim_deadline` emitted on line 129 —
        -- and `text - date` does not exist. Same for `resolved_dt - submitted_dt`
        -- below. This is the t_e242247b shape: the real arm only compiles once the
        -- slot's raw relation exists, and on test CT107 it did not until the
        -- 2026-10-25 reseed, so this file's first real run failed with
        -- `operator does not exist: text - date`.
        claim_deadline::date - created_at::date   as days_to_claim_deadline,
        submitted_dt::date                       as submitted_date,
        created_at::date                         as claim_created_date,

        -- Lifecycle as booleans, so a consumer filters on a fact rather than
        -- re-deriving the six-value vocabulary (and getting it subtly wrong).
        (memo_status in ('paid', 'rejected'))    as is_resolved,
        (memo_status = 'paid')                    as is_paid,
        (memo_status in ('open', 'submitted'))   as is_outstanding,
        (memo_status = 'rejected')                as is_rejected,
        -- Settled by NOT paying. The source CHECKs that these two carry no
        -- submitted_dt and no resolved_dt.
        (memo_status in ('expired', 'written_off')) as settled_without_payment,

        -- The vendor's clock: claim filed -> claim paid. NULL unless both stamps
        -- exist, so AVG() over it can only ever average real resolutions.
        case
            when submitted_dt is not null and resolved_dt is not null
                then round(extract(epoch from (resolved_dt::timestamptz - submitted_dt::timestamptz)) / 86400.0, 2)
        end                                       as days_to_resolve,

        -- The store's clock: memo raised -> claim filed. Measured against the
        -- deadline because that is the window the vendor granted us; a positive
        -- value means we filed with time to spare, a negative one means we were
        -- late (which the source's own CHECK forbids for a filed claim, so this
        -- is 0-or-positive on any row that was actually submitted).
        case
            when submitted_dt is not null
                then claim_deadline::date - submitted_dt::date
        end                                       as days_to_submit,

        -- The whole window we were given, whether or not we used it. Carried so a
        -- mart can report "this vendor gives us 14 days" without joining back to
        -- stg_inv_suppliers for a constant.
        claim_deadline::date - created_at::date   as credit_window_days,

        -- Recoverable money by who caused the shortfall. A warehouse_shortage /
        -- out_of_stock / delivery_missed is the vendor's side; a quality_reject is
        -- ours (we sent them goods we should not have) and weather_carrier_delay
        -- sits in between — nobody argues about it, so it is counted as NOT
        -- recoverable rather than being guessed either way. See the note in
        -- mart_vendor_performance.sql: this split is a policy reading of the
        -- reason vocabulary, so it lives in ONE place and is named.
        case
            when short_reason in ('warehouse_shortage', 'out_of_stock', 'delivery_missed')
                then credit_amount::numeric(12,2)
            else 0::numeric(12,2)
        end                                       as recoverable_value,

        -- Cash actually received. Distinct from recoverable_value: a memo can be
        -- recoverable and still unpaid, which is exactly the finding.
        case
            when memo_status = 'paid' then credit_amount::numeric(12,2)
            else 0::numeric(12,2)
        end                                       as paid_amount,

        -- Money we are owed right now: filed or open, not yet resolved.
        case
            when memo_status in ('open', 'submitted') then credit_amount::numeric(12,2)
            else 0::numeric(12,2)
        end                                       as outstanding_amount,

        -- Money we will never get: rejected, expired, or written off. Kept as its
        -- own column because "we wrote it off" is a management decision a
        -- claims-aging report has to be able to show next to "they refused".
        case
            when memo_status in ('rejected', 'expired', 'written_off')
                then credit_amount::numeric(12,2)
            else 0::numeric(12,2)
        end                                       as unrecovered_amount,

        _sdc_extracted_at                         as _extracted_at,
        -- Which branch produced this row. NOT business data; nothing filters on
        -- it. See stg_inv_short_ship_events for why it is here.
        {{ 'true' if relation_exists else 'false' }} as source_relation_available,
        {{ "'inv.supplier_credit_memos'" if relation_exists else "'absent'" }}
                                                     as _extract_source
    from source
)

select * from renamed
