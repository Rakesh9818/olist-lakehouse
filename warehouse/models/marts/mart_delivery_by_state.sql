-- Delivery performance by customer state: where are customers waiting longest?
select
    c.state                                                         as customer_state,
    count(*)                                                        as delivered_orders,
    round(avg(o.delivery_days), 1)                                  as avg_delivery_days,
    round(avg(case when o.is_late then 1.0 else 0 end), 3)          as late_rate
from {{ ref('fct_orders') }} o
join {{ ref('dim_customer') }} c on c.customer_id = o.customer_id
where o.delivered_at is not null
group by 1
order by late_rate desc
