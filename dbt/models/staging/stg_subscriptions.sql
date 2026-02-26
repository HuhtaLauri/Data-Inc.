select
  subscription_id,
  account_id,
  nullif(plan_id, '') as plan_id,
  status,
  cast(seats as integer) as seats,
  cast(started_at as timestamp) as started_at_utc,
  cast(canceled_at as timestamp) as canceled_at_utc,
  cast(current_period_start as timestamp) as current_period_start_utc,
  cast(current_period_end as timestamp) as current_period_end_utc,
  cast(dt as date) as snapshot_date
from {{ source('raw', 'subscriptions') }}
