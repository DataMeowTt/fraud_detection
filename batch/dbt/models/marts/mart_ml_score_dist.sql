-- ML score histogram (0.01 wide buckets) by label, for transactions the model scored
select
  {{ bd() }} as batch_date,
  floor(ml_score * 100) / 100 as score_bucket,
  is_fraud,
  count(*) as n_tx,
  sum(amount) as amount
from {{ silver_day('transactions') }} t
where ml_score is not null
group by 2, 3
