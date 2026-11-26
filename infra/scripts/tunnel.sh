#!/bin/bash
# Forward a node port to localhost over SSM (needs the session-manager-plugin).
#   tunnel.sh <dashboard|grafana|prometheus|flink|redisinsight|airflow> [local_port]
# airflow is on the batch-node (default local port 8088, as the dashboard already uses 8080).
source "$(dirname "$0")/common.sh"

NODE=stack
case "${1:-}" in
  dashboard)    PORT=8080 ;;
  grafana)      PORT=3000 ;;
  prometheus)   PORT=9090 ;;
  flink)        PORT=8081 ;;
  redisinsight) PORT=5540 ;;
  airflow)      PORT=8080; NODE=batch ;;
  *) echo "usage: tunnel.sh <dashboard|grafana|prometheus|flink|redisinsight|airflow> [local_port]"; exit 1 ;;
esac
DEFAULT_LOCAL=$PORT
[ "$1" = "airflow" ] && DEFAULT_LOCAL=8088
LOCAL_PORT="${2:-$DEFAULT_LOCAL}"

ID="$(instance_id "$NODE")"
[ -n "$ID" ] || { echo "$NODE is not running (infra/scripts/up.sh $NODE)"; exit 1; }

echo "http://localhost:$LOCAL_PORT -> $ID:$PORT  (Ctrl+C to close)"
aws ssm start-session --target "$ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters "portNumber=$PORT,localPortNumber=$LOCAL_PORT"
