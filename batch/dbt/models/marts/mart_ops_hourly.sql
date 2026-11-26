-- Throughput and decision latency per real hour (Vietnam time) and deciding layer
select
  {{ bd() }} as batch_date,
  hour(produced_at at time zone 'Asia/Ho_Chi_Minh') as real_hour,
  decided_by,
  count(*) as n_tx,
  approx_percentile(latency_ms, 0.5) as p50_ms,
  approx_percentile(latency_ms, 0.95) as p95_ms,
  approx_percentile(latency_ms, 0.99) as p99_ms,
  max(latency_ms) as max_ms,
  avg(queue_ms) as avg_queue_ms,
  avg(process_ms) as avg_process_ms,
  count_if(latency_ms > {{ var('sla_ms') }}) as n_over_sla
from {{ silver_day('transactions') }} t
group by 2, 3
