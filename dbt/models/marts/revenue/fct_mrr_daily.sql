{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['snapshot_date', 'account_id']
  )
}}

with subs as (
  select
    subscription_id,
    account_id,
    plan_id,
    status,
    seats,
    snapshot_date
  from {{ ref('int_subscriptions_daily') }}
  {% if is_incremental() %}
    where snapshot_date >= (
      select coalesce(max(snapshot_date), date '1900-01-01') from {{ this }}
    ) - interval '3 days'
  {% endif %}
),

plans as (
  select
    plan_id,
    plan_name,
    monthly_base_fee_usd
  from {{ ref('stg_plans') }}
)

select
  subs.snapshot_date,
  subs.account_id,
  subs.subscription_id,
  subs.plan_id,
  plans.plan_name,
  subs.status,
  subs.seats,
  case
    when subs.status = 'active' and subs.plan_id is not null then cast(plans.monthly_base_fee_usd as double)
    else 0.0
  end as mrr_usd
from subs
left join plans
  on subs.plan_id = plans.plan_id
