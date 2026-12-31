-- SCD Type 2 rule: every seller has exactly one current version.
select seller_id, count(*) filter (where is_current) as current_versions
from {{ ref('dim_seller') }}
group by seller_id
having count(*) filter (where is_current) != 1
