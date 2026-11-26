-- Transactions that matter for investigation: caught fraud (TP), false alarms (FP), missed fraud (FN)
select
  batch_date, tx_id, event_timestamp, sim_date, sim_hour, produced_at,
  amount, amount_bucket, txn_type, channel, counterparty_type, card_type,
  source_account_id, target_account_id, merchant_id, mcc, mcc_group,
  is_new_device, is_jailbroken, gps_lat, gps_lon, city, ip_prefix,
  session_duration, failed_login_count, failed_pin_count,
  is_fraud, fraud_pattern, intended_layer, decision, decided_by, detector, ml_score, outcome,
  caught_by_intended_layer, latency_ms
from {{ silver_day('transactions') }} t
where outcome in ('TP', 'FP', 'FN')
