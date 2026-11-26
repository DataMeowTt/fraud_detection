-- Data quality of the batch day: Silver checks + DLQ records by stage and error type
select
  {{ bd() }} as batch_date, 'CHECK' as source, check_name as name, level, value, threshold, passed
from {{ silver_day('quality_checks') }} q
union all
select
  {{ bd() }}, 'DLQ', concat(coalesce(stage, '?'), ':', coalesce(error_type, '?')), 'WARN', cast(count(*) as double), cast(null as double), false
from {{ silver_day('dlq_records') }} d
group by stage, error_type
