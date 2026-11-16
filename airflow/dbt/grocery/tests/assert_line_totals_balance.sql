-- Every transaction item's line_total must equal quantity * unit_price - discount.
-- The discount column is the DOLLAR amount discounted off the LINE, not a per-unit
-- amount (verisim d7f9942, in the slots from 2026-11-16; t_dc3748b7), so the
-- quantity is NOT multiplied by the discount. line_total is the net line amount.
-- Returns rows on failure (dbt fails if any rows returned).

select item_id, transaction_id, product_id,
       quantity, unit_price, discount, line_total,
       (quantity * unit_price - coalesce(discount, 0))::numeric(14, 4) as expected_line_total
from {{ ref('stg_pos_transaction_items') }}
where abs(line_total - (quantity * unit_price - coalesce(discount, 0))) > 0.01
