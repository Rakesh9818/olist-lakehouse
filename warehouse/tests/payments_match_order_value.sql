-- Payments should add up to items + freight. Real Olist data has a few mismatches (vouchers, rounding),
-- so this warns instead of failing the run, and the count is visible in every test report.
{{ config(severity='warn') }}
select order_id, order_value, payment_value
from {{ ref('fct_orders') }}
where order_status not in ('canceled', 'unavailable')
  and abs(order_value - payment_value) > 1
