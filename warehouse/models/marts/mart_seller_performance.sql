-- One row per seller: sales, late deliveries and review scores. Uses the seller's current location.
with seller_orders as (
    select distinct i.seller_id, i.order_id from {{ ref('fct_order_items') }} i
),

sales as (
    select seller_id, count(distinct order_id) as orders, count(*) as items, sum(price) as revenue
    from {{ ref('fct_order_items') }}
    group by seller_id
),

delivery as (
    select so.seller_id,
           avg(case when o.is_late then 1.0 else 0 end) filter (where o.is_late is not null) as late_rate,
           avg(o.delivery_days) as avg_delivery_days
    from seller_orders so
    join {{ ref('fct_orders') }} o using (order_id)
    group by so.seller_id
),

reviews as (
    select so.seller_id, avg(r.review_score) as avg_review_score, count(*) as reviews
    from seller_orders so
    join {{ ref('fct_reviews') }} r using (order_id)
    group by so.seller_id
)

select
    d.seller_id,
    d.city,
    d.state,
    s.orders,
    s.items,
    round(s.revenue, 2)                     as revenue,
    round(dl.late_rate, 3)                  as late_rate,
    round(dl.avg_delivery_days, 1)          as avg_delivery_days,
    round(r.avg_review_score, 2)            as avg_review_score,
    coalesce(r.reviews, 0)                  as reviews
from {{ ref('dim_seller') }} d
join sales s using (seller_id)
left join delivery dl using (seller_id)
left join reviews r using (seller_id)
where d.is_current
