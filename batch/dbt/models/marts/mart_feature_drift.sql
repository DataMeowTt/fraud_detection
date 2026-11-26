-- Per ML feature: missing rate, mean, p50/p95, and PSI against the previous batch day that had data.
-- PSI bins = the baseline day's deciles (deduplicated, so binary features get 2-3 bins).
with baseline_day as (
  select max(batch_date) as d from {{ source('silver', 'ml_features') }} where batch_date < {{ bd() }}
),
cur as ({{ features_long(silver_day('ml_features')) }}),
prev as (
  {{ features_long("(select m.* from " ~ source('silver', 'ml_features') ~ " m join baseline_day b on m.batch_date = b.d)") }}
),
edges as (
  select feature, array_distinct(approx_percentile(value, array[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9])) as e
  from prev where value is not null
  group by feature
),
cur_bins as (
  select c.feature, width_bucket(c.value, e.e) as bin, count(*) as n
  from cur c join edges e on c.feature = e.feature
  where c.value is not null
  group by 1, 2
),
prev_bins as (
  select p.feature, width_bucket(p.value, e.e) as bin, count(*) as n
  from prev p join edges e on p.feature = e.feature
  where p.value is not null
  group by 1, 2
),
shares as (
  select
    coalesce(c.feature, p.feature) as feature,
    greatest(cast(coalesce(c.n, 0) as double) / sum(coalesce(c.n, 0)) over (partition by coalesce(c.feature, p.feature)), 1e-4) as actual,
    greatest(cast(coalesce(p.n, 0) as double) / sum(coalesce(p.n, 0)) over (partition by coalesce(c.feature, p.feature)), 1e-4) as expected
  from cur_bins c full outer join prev_bins p on c.feature = p.feature and c.bin = p.bin
),
psi as (
  select feature, sum((actual - expected) * ln(actual / expected)) as psi from shares group by feature
),
stats as (
  select
    feature,
    count(*) as n,
    {{ ratio('count_if(value is null)', 'count(*)') }} as null_rate,
    avg(value) as mean,
    approx_percentile(value, 0.5) as p50,
    approx_percentile(value, 0.95) as p95
  from cur
  group by feature
)
select
  {{ bd() }} as batch_date,
  s.feature, s.n, s.null_rate, s.mean, s.p50, s.p95,
  p.psi,
  b.d as baseline_batch_date
from stats s
left join psi p on s.feature = p.feature
cross join baseline_day b
