-- Silver quarantines these; this test proves none slipped through to the warehouse.
select order_id from {{ ref('fct_orders') }}
where delivered_at < purchased_at
