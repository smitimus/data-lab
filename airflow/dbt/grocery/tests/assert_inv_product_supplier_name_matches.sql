-- SEMA-27: `inv.products.supplier_name` == `inv.suppliers.supplier_name`.
--
-- The source writes the denormalised display copy from the vendor row in the SAME
-- statement that sets supplier_id, so the two cannot disagree there. What CAN
-- disagree is the EDW: two routes walked at different times, a product loaded
-- before the vendor's name was corrected, or a supplier row that simply never
-- arrived. The harness asserts it at the source; this asserts it where the two
-- copies actually land, which is the only place a divergence becomes a wrong
-- number in a report.
--
-- WHY IT IS WORTH A TEST, GIVEN THE SOURCE ALREADY GUARANTEES IT: because the
-- whole card's instruction is "new consumers should join supplier_id, the name is
-- a display copy". The moment a consumer does that, a disagreement stops being a
-- cosmetic duplicate and becomes a vendor-performance row whose name says one
-- vendor while its fill rate belongs to another. That is the exact confusion this
-- card exists to end.
--
-- THE ASYMMETRY, and why both directions are checked separately:
--   * a product WITH a supplier_id whose name disagrees with the vendor row is a
--     stale copy — the defect;
--   * a product with a supplier_name but NO supplier_id is an UNBACKED name: it
--     claims a vendor that cannot be resolved. That is also a defect, and it is
--     the one that would survive a naive "join on supplier_id" migration by simply
--     dropping those products out of every vendor report while they still carry a
--     name in a legacy one.
--
-- `supplier_id_available` gates both branches. On a slot predating t_57b1a1ab the
-- API does not serve supplier_id at all, so EVERY product has a typed NULL id and
-- an unbacked name — which is a fact about the slot, not a finding about the data.
-- Asserting without the gate would take the staging suite red on both current
-- slots for a condition that is exactly as true as "the vendor table has not been
-- generated yet". That is the false-alarm rule this whole block obeys.

with products as (
    select * from {{ ref('stg_inv_products') }}
),

suppliers as (
    select supplier_id, supplier_name from {{ ref('stg_inv_suppliers') }}
),

-- Rows where the source actually gave us a supplier_id to check.
checked as (
    select
        p.inv_product_id,
        p.product_id,
        p.supplier_id,
        p.supplier_name,
        s.supplier_name as canonical_supplier_name
    from products p
    left join suppliers s
      on s.supplier_id = p.supplier_id
    where p.supplier_id_available = true
)

-- The vendor id does not resolve at all.
select
    'supplier_id_unresolvable'                    as failure_kind,
    c.inv_product_id                              as offending_id,
    c.product_id                                  as context_a,
    c.supplier_id                                 as context_b,
    'product names supplier ' || c.supplier_name
        || ' but that supplier_id is not in stg_inv_suppliers'
        as detail
from checked c
where c.supplier_id is not null
  and c.canonical_supplier_name is null

union all

-- Both present and they disagree. A stale denormalised copy, or a product loaded
-- before the vendor was renamed.
select
    'supplier_name_disagrees',
    c.inv_product_id,
    c.product_id,
    c.supplier_name,
    'product says ''' || c.supplier_name
        || ''' but the vendor row says ''' || c.canonical_supplier_name || ''''
from checked c
where c.supplier_id is not null
  and c.canonical_supplier_name is not null
  and c.supplier_name is distinct from c.canonical_supplier_name

union all

-- An unbacked name: claims a vendor, resolves to nothing.
select
    'supplier_name_without_id',
    c.inv_product_id,
    c.product_id,
    c.supplier_name,
    'product carries a supplier_name but no supplier_id'
from checked c
where c.supplier_id is null
  and nullif(btrim(c.supplier_name), '') is not null
  and not exists (
        select 1
        from suppliers s2
        where s2.supplier_name = c.supplier_name
  )

union all

-- The same two facts on RECEIPTS. A receipt carries its own supplier_name display
-- copy and its own supplier_id, written in the same INSERT, so the same drift is
-- possible — and a drifted receipt supplier_name is what an older mart that still
-- groups by name would keep reporting.
select
    'receipt_supplier_name_disagrees',
    r.receipt_id,
    r.location_id,
    r.supplier_name,
    'receipt says ''' || r.supplier_name || ''' but the vendor row says '''
        || s.supplier_name || ''''
from {{ ref('stg_inv_receipts') }} r
join {{ ref('stg_inv_suppliers') }} s
  on s.supplier_id = r.supplier_id
where r.supplier_id_available = true
  and r.supplier_id is not null
  and r.supplier_name is distinct from s.supplier_name

union all

select
    'receipt_supplier_id_unresolvable',
    r.receipt_id,
    r.location_id,
    r.supplier_id,
    'receipt names a supplier that is not in stg_inv_suppliers'
from {{ ref('stg_inv_receipts') }} r
left join {{ ref('stg_inv_suppliers') }} s
  on s.supplier_id = r.supplier_id
where r.supplier_id_available = true
  and r.supplier_id is not null
  and s.supplier_id is null
