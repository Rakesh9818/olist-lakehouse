select * exclude (_ingest_date), _ingest_date as ingest_date
from {{ source('silver', 'order_items') }}
