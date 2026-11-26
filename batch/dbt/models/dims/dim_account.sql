-- Account pool snapshot (type 1: replaced every run)
select
  account_id, persona, kyc_level, kyc_status, account_age_days, age_bucket, home_city,
  avg_amount_24h, avg_amount_7d, avg_amount_30d,
  cardinality(familiar_account) as n_familiar_accounts
from {{ source('silver', 'accounts') }}
