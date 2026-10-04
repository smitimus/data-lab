-- SEMA-19: a credit memo claims EXACTLY the shortfall it was raised against.
--     inv.supplier_credit_memos.credit_quantity == inv.short_ship_events.quantity_short
--     inv.supplier_credit_memos.credit_amount   == inv.short_ship_events.short_value
--
-- Why this must be a singular test: it is a comparison BETWEEN two relations. A
-- column expectation on `credit_quantity` can assert it is positive; it cannot
-- assert it equals another table's number for the same event. That gap is where a
-- claim quietly stops matching reality — a memo raised for 10 cases and settled for
-- 8 is the vendor's least favourite kind of finding, and it is invisible to every
-- single-table test in the project.
--
-- WHY IT MATTERS COMMERCIALLY, not just arithmetically: this equality is what makes
-- "how much money did we get back from vendor X" a trustworthy number. Break it and
-- recoverable_value in mart_vendor_performance measures the store's bookkeeping
-- rather than the vendor's performance.
--
-- Also checked here, because they are the same relationship seen from the other
-- side: the memo must name the SAME vendor and the SAME product/location as the
-- shortfall. A memo pointing at vendor A for vendor B's shortfall is the single
-- most consequential thing this feed could get wrong — it credits the wrong
-- vendor, and verisim SEMA-14 exists on the source to prevent exactly that. The
-- denormalised supplier_id / product_id / location_id on the memo route are joins
-- the API performed, so they are worth re-asserting rather than trusting.
--
-- VACUOUS on a slot predating t_57b1a1ab (both models degrade to zero rows).
-- ON A SLOT WHERE THE SOURCE IS PRESENT, an inner join that cannot match IS the
-- finding: it means the API served a memo whose shortfall is not in the feed.

with memos as (
    select * from {{ ref('stg_inv_supplier_credit_memos') }}
),

shorts as (
    select * from {{ ref('stg_inv_short_ship_events') }}
),

-- Every memo, joined to the shortfall it claims.
paired as (
    select
        m.credit_memo_id,
        m.short_ship_id,
        m.supplier_id            as memo_supplier_id,
        s.supplier_id            as short_supplier_id,
        m.product_id             as memo_product_id,
        s.product_id             as short_product_id,
        m.location_id            as memo_location_id,
        s.location_id            as short_location_id,
        m.credit_quantity,
        s.quantity_short,
        m.credit_amount,
        s.short_value
    from memos m
    join shorts s
      on s.short_ship_id = m.short_ship_id
)

-- A memo with no matching shortfall at all. Reported as its own branch because a
-- LEFT JOIN miss and a value mismatch are different defects with different fixes:
-- one is a missing row in the short-ship load, the other is a bad claim.
select
    'memo_short_ship_unresolvable' as failure_kind,
    p.credit_memo_id             as offending_id,
    p.short_ship_id              as context_a,
    p.memo_supplier_id           as context_b,
    'no short_ship_event matches this memo''s short_ship_id' as detail
from paired p
where p.short_supplier_id is null

union all

-- The money/quantity mismatch (SEMA-19 proper). Both halves in one branch because
-- they are the same defect — a claim that does not match its shortfall — and a
-- reader wants the row, not two reports of it.
select
    'memo_amount_mismatch',
    p.credit_memo_id,
    p.credit_quantity::text,
    p.credit_amount::text,
    'credit_quantity/credit_amount != quantity_short/short_value'
from paired p
where p.short_supplier_id is not null
  and (
        abs(p.credit_quantity - p.quantity_short)      > 0.0005
     or abs(p.credit_amount   - p.short_value)          > 0.005
      )

union all

-- The memo names a different vendor than the shortfall did. This is the wrong-
-- vendor-credit defect, and it is the reason SEMA-14 exists on the source.
select
    'memo_supplier_mismatch',
    p.credit_memo_id,
    p.memo_supplier_id,
    p.short_supplier_id,
    'memo.supplier_id != short_ship_event.supplier_id'
from paired p
where p.short_supplier_id is not null
  and p.memo_supplier_id is distinct from p.short_supplier_id

union all

select
    'memo_product_mismatch',
    p.credit_memo_id,
    p.memo_product_id,
    p.short_product_id,
    'memo.product_id != short_ship_event.product_id'
from paired p
where p.short_supplier_id is not null
  and p.memo_product_id is distinct from p.short_product_id

union all

select
    'memo_location_mismatch',
    p.credit_memo_id,
    p.memo_location_id,
    p.short_location_id,
    'memo.location_id != short_ship_event.location_id'
from paired p
where p.short_supplier_id is not null
  and p.memo_location_id is distinct from p.short_location_id

union all

-- A claim against a shortfall the vendor's terms do not permit. The source CHECKs
-- `NOT is_creditable OR quantity_short > 0`, but the memo table does not carry
-- is_creditable, so the join is the only place this can be seen from the EDW. A
-- memo on a non-creditable short means either the source wrote it anyway or the
-- claim was filed against the wrong event.
select
    'memo_on_non_creditable_short',
    p.credit_memo_id,
    p.short_ship_id,
    s.is_creditable::text,
    'a memo exists for a shortfall the vendor''s terms mark non-creditable'
from paired p
join shorts s
  on s.short_ship_id = p.short_ship_id
where s.is_creditable = false
