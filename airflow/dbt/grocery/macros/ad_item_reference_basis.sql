{% macro ad_item_reference_basis(ad_item_alias='ai', product_alias='p', tolerance=0.02) %}
{#-
  Is this ad item's advertised price a discount off the SKU's REFERENCE price?

  WHY THIS EXISTS (data-lab t_8686afda, source verisim c0e1da4 / PR #29)
  A weekly ad is a published discount off the SKU's everyday shelf price, so the
  generator now writes

      pricing.ad_items.promoted_price = reference_price * (1 - discount_pct)

  Before c0e1da4 it wrote `current_price * (1 - discount_pct)` at MATERIALISATION
  time, against a shelf price that ran away from its pivot (the old walk was a
  +1%-mean multiplicative walk with no anchor: measured 7.38x median / 61.4x max
  after 22 days on test/107). Rows materialised by that code advertise a price
  no till ever charged: measured on test/107, `promoted_price / reference_price`
  reaches 5.70 on the 2026-11-09 window and 36.08 on the 2026-11-16 one, against
  a 0.60-0.90 discount band on the windows that were materialised while the
  shelf price still sat near its pivot.

  WHY THE PREDICATE IS THE IDENTITY AND NOT A DATE CUT-OVER
  A `created_at >= <deploy instant>` boundary was the obvious candidate and it is
  wrong for this source: a reseed RE-MATERIALISES the whole ad history at a new
  clock (the 30-day backfill gap-fills the ad windows it covers), so on a
  reseeded slot every row is newer than any deploy cut-over while the rows it
  would have excluded are now CORRECT. The property that actually distinguishes
  the two eras is arithmetic and belongs to the row: either the advertised price
  is exactly `reference_price * (1 - discount_pct)` or it is a function of a
  shelf price that no longer exists. Testing that identity is slot-independent,
  survives a reseed, and cannot silently start passing because a clock moved.

  The tolerance is a cent plus the source's own 2-dp rounding on all three
  inputs (`measured max |promoted - reference*(1-d)| on dev/106 = 0.0`,
  re-measured after the reseed and recorded on t_8686afda). A row with a NULL
  promoted_price or discount_pct cannot be vouched for and is treated as NOT on
  the reference basis, so it is excluded rather than published as a discount.

  Consumers must not "correct" a failing row by recomputing the price in dbt:
  that would invent a price the source never published, and the exclusion is
  exactly the statement that the row is unusable.
-#}
(case
    when {{ ad_item_alias }}.promoted_price is null
      or {{ ad_item_alias }}.discount_pct is null
      or {{ product_alias }}.reference_price is null
      or {{ product_alias }}.reference_price <= 0
    then false
    else abs(
             nullif({{ ad_item_alias }}.promoted_price, '')::numeric
             - {{ product_alias }}.reference_price
               * (1 - nullif({{ ad_item_alias }}.discount_pct, '')::numeric / 100)
         ) <= {{ tolerance }}
 end)
{% endmacro %}
