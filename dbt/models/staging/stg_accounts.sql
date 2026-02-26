select
  account_id,
  account_name,
  cast(created_at as timestamp) as created_at_utc,
  status,
  industry,
  country,
  segment,
  cast(size_score as integer) as size_score,
  cast(dt as date) as snapshot_date
from {{ source('raw', 'accounts') }}
