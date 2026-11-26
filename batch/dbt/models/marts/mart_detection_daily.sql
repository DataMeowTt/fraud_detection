-- Detection quality per simulated day, fraud pattern and the layer/detector that decided
select
  {{ bd() }} as batch_date,
  sim_date,
  fraud_pattern,
  decided_by,
  coalesce(detector, 'NONE') as detector,
  coalesce(decision, 'NONE') as decision,
  count(*) as n_tx,
  count_if(is_fraud) as n_fraud,
  count_if(outcome = 'TP') as tp,
  count_if(outcome = 'FP') as fp,
  count_if(outcome = 'FN') as fn,
  count_if(outcome = 'TN') as tn,
  count_if(caught_by_intended_layer = false) as n_wrong_layer,
  sum(amount) as amount_total,
  coalesce(sum(amount) filter (where is_fraud and decision = 'BLOCK'), 0) as amount_fraud_blocked,
  coalesce(sum(amount) filter (where is_fraud and decision = 'ALERT'), 0) as amount_fraud_alerted,
  coalesce(sum(amount) filter (where is_fraud and not is_flagged), 0) as amount_fraud_leaked,
  coalesce(sum(amount) filter (where not is_fraud and decision = 'BLOCK'), 0) as amount_normal_blocked
from {{ silver_day('transactions') }} t
group by 2, 3, 4, 5, 6
