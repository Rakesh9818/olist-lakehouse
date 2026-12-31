-- Fact: one row per order. Incremental by ingest day: each Airflow run rebuilds only its own day,
-- and delete+insert on ingest_date makes reruns and backfills safe.
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='ingest_date') }}

with orders as (
    select * from {{ ref('stg_orders') }}
    {% if is_incremental() %}
      {% if var('run_date') %}
    where ingest_date = cast('{{ var("run_date") }}' as date)
      {% else %}
    where ingest_date >= (select coalesce(max(ingest_date), date '1900-01-01') from {{ this }})
      {% endif %}
    {% endif %}
),

items as (
    select order_id, count(*) as item_count, sum(price) as items_value, sum(freight_value) as freight_value
    from {{ ref('stg_order_items') }}
    group by order_id
),

payments as (
    select order_id, sum(payment_value) as payment_value, max(payment_installments) as max_installments,
           count(*) as payment_count
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.purchased_at,
    cast(o.purchased_at as date)                                       as purchase_date,
    cast(strftime(o.purchased_at, '%Y%m%d') as integer)                as date_key,
    o.approved_at,
    o.shipped_at,
    o.delivered_at,
    o.estimated_delivery_at,
    date_diff('day', o.purchased_at, o.delivered_at)                   as delivery_days,
    case when o.delivered_at is null then null
         else cast(o.delivered_at as date) > cast(o.estimated_delivery_at as date) end as is_late,
    coalesce(i.item_count, 0)                                          as item_count,
    coalesce(i.items_value, 0)                                         as items_value,
    coalesce(i.freight_value, 0)                                       as freight_value,
    coalesce(i.items_value, 0) + coalesce(i.freight_value, 0)          as order_value,
    coalesce(p.payment_value, 0)                                       as payment_value,
    p.payment_count,
    p.max_installments,
    o.ingest_date
from orders o
left join items i using (order_id)
left join payments p using (order_id)
