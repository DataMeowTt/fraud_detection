-- mart_detection_daily must account for every Silver transaction of the batch day (no row lost in the grouping)
with mart as (
  select coalesce(sum(n_tx), 0) as n from {{ ref('mart_detection_daily') }} where batch_date = {{ bd() }}
),
silver as (
  select count(*) as n from {{ source('silver', 'transactions') }} where batch_date = {{ bd() }}
)
select mart.n as mart_rows, silver.n as silver_rows
from mart cross join silver
where mart.n <> silver.n
