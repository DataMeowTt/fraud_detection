#!/bin/bash
# Trigger fraud_daily for each batch day, one after the other, wait for them, upload the Airflow logs to S3, then
# power off (shutdown = terminate for this launch template).
#   batch days: instance tag BatchDates (YYYY-MM-DD,YYYY-MM-DD), else tag BatchDate, else yesterday in Vietnam time
#   tag BatchUntil (ISO timestamp): extend the day past midnight up to it (a benchmark run that crossed midnight is
#               still one batch day)
#   tag Notify=true: email the outcome when done (fraud_batch.notify, SNS topic NOTIFY_TOPIC_ARN)
#   tag KeepAlive=true: leave the node running afterwards (it still terminates at its TTL)
set -uo pipefail
source /etc/fraud/instance.env
cd "$(dirname "$0")"
export AIRFLOW_JWT_SECRET="$(cat .jwt-secret)"

IMDS=http://169.254.169.254/latest
TOKEN=$(curl -sX PUT "$IMDS/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 600")
tag() { curl -sf -H "X-aws-ec2-metadata-token: $TOKEN" "$IMDS/meta-data/tags/instance/$1"; }
DAYS="$(tag BatchDates || tag BatchDate || TZ=Asia/Ho_Chi_Minh date -d yesterday +%F)"
UNTIL="$(tag BatchUntil || echo "")"
KEEP="$(tag KeepAlive || echo false)"
NOTIFY="$(tag Notify || echo false)"
OUTCOMES=()   # day=state, for the email

compose() { docker compose --env-file /etc/fraud/instance.env "$@"; }
airflow() { compose exec -T airflow-scheduler airflow "$@"; }

finish() {
  for day in ${DAYS//,/ }; do
    aws s3 sync logs/ "s3://$S3_BUCKET/batch-logs/$day/" --region "$AWS_REGION" --only-show-errors || true
  done
  if [ "$NOTIFY" = "true" ] && [ ${#OUTCOMES[@]} -gt 0 ]; then
    compose exec -T airflow-scheduler python -m fraud_batch.notify --days "$(IFS=,; echo "${OUTCOMES[*]}")" || true
  fi
  if [ "$KEEP" = "true" ]; then echo "KeepAlive=true: not powering off"; else shutdown -h now; fi
}
trap finish EXIT

echo "waiting for Airflow to load fraud_daily..."
for _ in $(seq 90); do
  airflow dags list -o plain 2>/dev/null | grep -q fraud_daily && break
  sleep 10
done

FAILED=0
for DAY in ${DAYS//,/ }; do
  RUN_ID="batch__${DAY}__$(date -u +%Y%m%dT%H%M%S)"
  if ! airflow dags trigger fraud_daily --run-id "$RUN_ID" --conf "{\"batch_date\": \"$DAY\", \"until\": \"$UNTIL\"}"; then
    OUTCOMES+=("$DAY=not_triggered"); FAILED=1; continue
  fi
  echo "triggered $RUN_ID"
  while true; do
    sleep 30
    # the CLI prints log lines before the JSON array
    STATE=$(airflow dags list-runs fraud_daily -o json 2>/dev/null | grep '^\[' \
      | python3 -c "import json,sys; print(next((r['state'] for r in json.load(sys.stdin) if r['run_id']=='$RUN_ID'), 'unknown'))")
    case "$STATE" in
      success) echo "$RUN_ID: success"; OUTCOMES+=("$DAY=success"); break ;;
      failed)  echo "$RUN_ID: failed"; OUTCOMES+=("$DAY=failed"); FAILED=1; break ;;
    esac
  done
done
exit $FAILED
