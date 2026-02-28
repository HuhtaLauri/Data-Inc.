select *
from {{ ref('fct_mrr_daily') }}
where mrr_usd < 0
