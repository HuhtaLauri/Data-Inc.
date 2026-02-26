select
  plan_id,
  plan_name,
  monthly_base_fee_usd,
  included_api_calls,
  included_compute_minutes,
  included_ingest_mb,
  overage_api_call_usd,
  overage_compute_minute_usd,
  overage_ingest_mb_usd,
  max_seats
from {{ source('raw', 'plans') }}
