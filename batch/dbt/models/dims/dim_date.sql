-- Simulated calendar days seen in Silver (one generator run covers ~60 simulated days per real hour)
select
  cast(date_format(sim_date, '%Y%m%d') as integer) as date_key,
  sim_date,
  year(sim_date) as year,
  quarter(sim_date) as quarter,
  month(sim_date) as month,
  week(sim_date) as week,
  day_of_week(sim_date) as day_of_week,
  day_of_week(sim_date) >= 6 as is_weekend
from (select distinct sim_date from {{ source('silver', 'transactions') }}) d
