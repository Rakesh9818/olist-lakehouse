-- Fact: one row per review. Reviews arrive days after the order, so they have their own fact table
-- and their own ingest day.
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='ingest_date') }}

select
    md5(review_id || '|' || order_id)                                  as review_key,
    review_id,
    order_id,
    review_score,
    cast(strftime(created_at, '%Y%m%d') as integer)                    as date_key,
    created_at,
    answered_at,
    date_diff('hour', created_at, answered_at)                         as response_hours,
    comment_message is not null                                        as has_comment,
    ingest_date
from {{ ref('stg_reviews') }}
{% if is_incremental() %}
  {% if var('run_date') %}
where ingest_date = cast('{{ var("run_date") }}' as date)
  {% else %}
where ingest_date >= (select coalesce(max(ingest_date), date '1900-01-01') from {{ this }})
  {% endif %}
{% endif %}
