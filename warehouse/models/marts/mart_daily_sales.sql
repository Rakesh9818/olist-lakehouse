-- Daily sales by customer state and product category, ready for a dashboard.
select
    o.purchase_date,
    c.state                                  as customer_state,
    p.category,
    count(distinct o.order_id)               as orders,
    count(*)                                 as items,
    round(sum(i.price), 2)                   as revenue,
    round(sum(i.freight_value), 2)           as freight
from {{ ref('fct_order_items') }} i
join {{ ref('fct_orders') }} o using (order_id)
join {{ ref('dim_customer') }} c on c.customer_id = o.customer_id
join {{ ref('dim_product') }} p on p.product_id = i.product_id
group by 1, 2, 3
