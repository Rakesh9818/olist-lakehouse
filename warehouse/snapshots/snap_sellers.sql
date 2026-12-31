{# SCD Type 2: keep every version of a seller. A new version starts when a seller's details arrive
   with a newer version_date (for example, the seller moved city). #}
{% snapshot snap_sellers %}
{{
    config(
        target_schema='snapshots',
        unique_key='seller_id',
        strategy='timestamp',
        updated_at='version_date'
    )
}}
select * from {{ source('silver', 'sellers') }}
{% endsnapshot %}
