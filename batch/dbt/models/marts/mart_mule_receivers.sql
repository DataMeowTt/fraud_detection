-- P2P receivers: how many people send to them, how much, how much of it is fraud (mule candidates)
with tx as (
  select * from {{ silver_day('transactions') }} t where counterparty_type = 'P2P'
),
acc as (select account_id, familiar_account from {{ source('silver', 'accounts') }})
select
  {{ bd() }} as batch_date,
  tx.target_account_id as account_id,
  receiver.account_id is not null as is_pool_account,
  count(*) as n_received,
  count(distinct tx.source_account_id) as n_senders,
  count(distinct tx.source_account_id) filter (
    where sender.familiar_account is null or not contains(sender.familiar_account, tx.target_account_id)
  ) as n_unfamiliar_senders,
  count(distinct tx.source_account_id) filter (where tx.is_fraud) as n_victims,
  sum(tx.amount) as amount_received,
  coalesce(sum(tx.amount) filter (where tx.is_fraud), 0) as amount_fraud,
  coalesce(sum(tx.amount) filter (where tx.is_fraud and not tx.is_flagged), 0) as amount_fraud_leaked,
  count_if(tx.is_fraud) as n_fraud,
  count_if(tx.is_flagged) as n_flagged,
  min(tx.event_timestamp) as first_seen,
  max(tx.event_timestamp) as last_seen
from tx
left join acc sender on tx.source_account_id = sender.account_id
left join acc receiver on tx.target_account_id = receiver.account_id
group by 2, 3
