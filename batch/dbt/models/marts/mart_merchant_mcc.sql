-- Merchants and their MCC: fraud volume, card spend
select
  {{ bd() }} as batch_date,
  mcc, mcc_group, merchant_id,
  count(*) as n_tx,
  count_if(is_fraud) as n_fraud,
  count_if(is_flagged) as n_flagged,
  sum(amount) as amount,
  coalesce(sum(amount) filter (where is_fraud), 0) as amount_fraud,
  coalesce(sum(amount) filter (where card_type = 'Credit'), 0) as amount_credit
from {{ silver_day('transactions') }} t
where merchant_id is not null
group by 2, 3, 4
