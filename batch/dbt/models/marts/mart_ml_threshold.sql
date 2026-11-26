-- What-if: precision/recall among ML-scored transactions if everything scoring >= threshold were flagged
with dist as (
  select * from {{ ref('mart_ml_score_dist') }} where batch_date = {{ bd() }}
),
thresholds as (
  select x / 100e0 as threshold from unnest(sequence(5, 95, 5)) as u(x)
),
counts as (
  select
    t.threshold,
    coalesce(sum(d.n_tx) filter (where d.is_fraud and d.score_bucket >= t.threshold - 1e-9), 0) as tp,
    coalesce(sum(d.n_tx) filter (where not d.is_fraud and d.score_bucket >= t.threshold - 1e-9), 0) as fp,
    coalesce(sum(d.n_tx) filter (where d.is_fraud and d.score_bucket < t.threshold - 1e-9), 0) as fn,
    coalesce(sum(d.n_tx) filter (where not d.is_fraud and d.score_bucket < t.threshold - 1e-9), 0) as tn,
    coalesce(sum(d.amount) filter (where d.is_fraud and d.score_bucket >= t.threshold - 1e-9), 0) as amount_fraud_caught
  from thresholds t cross join dist d
  group by t.threshold
)
select
  {{ bd() }} as batch_date,
  threshold, tp, fp, fn, tn, amount_fraud_caught,
  {{ ratio('tp', 'tp + fp') }} as precision,
  {{ ratio('tp', 'tp + fn') }} as recall,
  {{ ratio('2 * tp', '2 * tp + fp + fn') }} as f1
from counts
