select
  user_id,
  account_id,
  lower(email) as email,
  role,
  cast(is_active as boolean) as is_active,
  cast(created_at as timestamp) as created_at_utc,
  cast(dt as date) as snapshot_date
from {{ source('raw', 'users') }}
