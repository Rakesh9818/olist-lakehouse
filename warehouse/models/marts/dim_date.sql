with bounds as (
    select
        least(min(cast(o.purchased_at as date)), min(cast(r.created_at as date))) as first_day,
        greatest(max(cast(o.purchased_at as date)), max(cast(r.created_at as date))) as last_day
    from {{ ref('stg_orders') }} o
    full outer join {{ ref('stg_reviews') }} r on false
),

days as (
    select cast(unnest(generate_series(first_day, last_day, interval 1 day)) as date) as calendar_date
    from bounds
    where first_day is not null
)

select
    cast(strftime(calendar_date, '%Y%m%d') as integer)  as date_key,
    calendar_date,
    year(calendar_date)                                  as year,
    quarter(calendar_date)                               as quarter,
    month(calendar_date)                                 as month,
    strftime(calendar_date, '%b')                        as month_name,
    weekofyear(calendar_date)                            as week_of_year,
    date_trunc('week', calendar_date)                    as week_start,
    isodow(calendar_date)                                as day_of_week,
    isodow(calendar_date) in (6, 7)                      as is_weekend
from days
