select
  subscription_id,
  account_id,
  plan_id,
  status,
  seats,
  started_at_utc,
  canceled_at_utc,
  current_period_start_utc,
  current_period_end_utc,
  snapshot_date
from {{ ref('stg_subscriptions') }}
