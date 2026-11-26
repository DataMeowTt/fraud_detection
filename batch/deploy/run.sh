#!/bin/bash
# Trigger fraud_daily for one batch day, wait for it, upload the Airflow logs to S3, then power off
# (shutdown = terminate for this launch template).
#   batch day: instance tag BatchDate (YYYY-MM-DD), else yesterday in Vietnam time
#   tag KeepAlive=true: leave the node running afterwards (it still terminates at its TTL)
set -uo pipefail
source /etc/fraud/instance.env
cd "$(dirname "$0")"
export AIRFLOW_JWT_SECRET="$(cat .jwt-secret)"

IMDS=http://169.254.169.254/latest
TOKEN=$(curl -sX PUT "$IMDS/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 600")
tag() { curl -sf -H "X-aws-ec2-metadata-token: $TOKEN" "$IMDS/meta-data/tags/instance/$1"; }
DAY="$(tag BatchDate || TZ=Asia/Ho_Chi_Minh date -d yesterday +%F)"
KEEP="$(tag KeepAlive || echo false)"

finish() {
  aws s3 sync logs/ "s3://$S3_BUCKET/batch-logs/$DAY/" --region "$AWS_REGION" --only-show-errors || true
  if [ "$KEEP" = "true" ]; then echo "KeepAlive=true: not powering off"; else shutdown -h now; fi
}
trap finish EXIT

airflow() { docker compose --env-file /etc/fraud/instance.env exec -T airflow-scheduler airflow "$@"; }

echo "waiting for Airflow to load fraud_daily..."
for _ in $(seq 90); do
  airflow dags list -o plain 2>/dev/null | grep -q fraud_daily && break
  sleep 10
done

RUN_ID="batch__${DAY}__$(date -u +%Y%m%dT%H%M%S)"
airflow dags trigger fraud_daily --run-id "$RUN_ID" --conf "{\"batch_date\": \"$DAY\"}" || exit 1
echo "triggered $RUN_ID"

while true; do
  sleep 30
  # the CLI prints log lines before the JSON array
  STATE=$(airflow dags list-runs fraud_daily -o json 2>/dev/null | grep '^\[' \
    | python3 -c "import json,sys; print(next((r['state'] for r in json.load(sys.stdin) if r['run_id']=='$RUN_ID'), 'unknown'))")
  case "$STATE" in
    success) echo "$RUN_ID: success"; exit 0 ;;
    failed)  echo "$RUN_ID: failed"; exit 1 ;;
  esac
done
