-- When fraud happens (simulated hour, Vietnam time) and how well each hour is covered
select
  {{ bd() }} as batch_date,
  sim_hour,
  fraud_pattern,
  count(*) as n_tx,
  count_if(is_fraud) as n_fraud,
  count_if(outcome = 'TP') as tp,
  count_if(outcome = 'FN') as fn,
  count_if(outcome = 'FP') as fp
from {{ silver_day('transactions') }} t
group by 2, 3
