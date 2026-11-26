-- Customer segments (by the sender's profile): who gets targeted, who loses money, who is blocked wrongly
select
  {{ bd() }} as batch_date,
  a.persona, a.kyc_level, a.kyc_status, a.age_bucket, a.home_city,
  count(distinct t.source_account_id) as n_accounts,
  count(*) as n_tx,
  count_if(t.is_fraud) as n_fraud_tx,
  count(distinct t.source_account_id) filter (where t.is_fraud) as n_victims,
  coalesce(sum(t.amount) filter (where t.is_fraud and not t.is_flagged), 0) as amount_lost,
  count_if(t.outcome = 'FP') as n_false_alarm,
  count_if(not t.is_fraud and t.decision = 'BLOCK') as n_wrongly_blocked
from {{ silver_day('transactions') }} t
join {{ source('silver', 'accounts') }} a on t.source_account_id = a.account_id
group by 2, 3, 4, 5, 6
