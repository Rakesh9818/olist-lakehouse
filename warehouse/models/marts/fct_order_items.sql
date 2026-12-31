-- Fact: one row per item in an order. Each item points to the seller VERSION that was valid
-- when the order was placed (point-in-time join to the SCD Type 2 seller dimension).
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='ingest_date') }}

with orders as (
    select order_id, purchased_at, ingest_date from {{ ref('stg_orders') }}
    {% if is_incremental() %}
      {% if var('run_date') %}
    where ingest_date = cast('{{ var("run_date") }}' as date)
      {% else %}
    where ingest_date >= (select coalesce(max(ingest_date), date '1900-01-01') from {{ this }})
      {% endif %}
    {% endif %}
)

select
    md5(i.order_id || '|' || cast(i.order_item_id as varchar))         as order_item_key,
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    s.seller_key,
    cast(strftime(o.purchased_at, '%Y%m%d') as integer)                as date_key,
    i.price,
    i.freight_value,
    i.shipping_limit_at,
    o.ingest_date
from {{ ref('stg_order_items') }} i
join orders o using (order_id)
left join {{ ref('dim_seller') }} s
    on s.seller_id = i.seller_id
   and o.purchased_at >= s.valid_from
   and (s.valid_to is null or o.purchased_at < s.valid_to)
