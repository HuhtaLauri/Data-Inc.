select
  snapshot_date,
  account_id,
  count(*) as n
from {{ ref('fct_mrr_daily') }}
group by 1, 2
having count(*) > 1
