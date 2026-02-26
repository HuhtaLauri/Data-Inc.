select
  event_id,
  cast(occurred_at as timestamp) as occurred_at_utc,
  cast(received_at as timestamp) as received_at_utc,
  account_id,
  nullif(user_id, '') as user_id,
  event_type,
  cast(units as bigint) as units,
  idempotency_key,
  source,
  metadata_json,
  cast(dt as date) as ingestion_date
from {{ source('raw', 'usage_events') }}
