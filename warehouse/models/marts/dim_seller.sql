-- Seller dimension with full history (SCD Type 2), built from the snapshot.
-- The first version of each seller is made valid from 1900-01-01, so orders placed before the
-- warehouse started still find the seller version that applied to them.
select
    dbt_scd_id                                                       as seller_key,
    seller_id,
    zip_prefix,
    city,
    state,
    case
        when row_number() over (partition by seller_id order by dbt_valid_from) = 1
            then timestamp '1900-01-01'
        else dbt_valid_from
    end                                                              as valid_from,
    dbt_valid_to                                                     as valid_to,
    dbt_valid_to is null                                             as is_current
from {{ ref('snap_sellers') }}
