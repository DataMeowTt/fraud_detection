#!/bin/bash
# Forward a stack-node port to localhost over SSM (needs the session-manager-plugin).
#   tunnel.sh <dashboard|grafana|prometheus|flink|redisinsight> [local_port]
source "$(dirname "$0")/common.sh"

case "${1:-}" in
  dashboard)    PORT=8080 ;;
  grafana)      PORT=3000 ;;
  prometheus)   PORT=9090 ;;
  flink)        PORT=8081 ;;
  redisinsight) PORT=5540 ;;
  *) echo "usage: tunnel.sh <dashboard|grafana|prometheus|flink|redisinsight> [local_port]"; exit 1 ;;
esac
LOCAL_PORT="${2:-$PORT}"

ID="$(instance_id stack)"
[ -n "$ID" ] || { echo "stack is not running (infra/scripts/up.sh stack)"; exit 1; }

echo "http://localhost:$LOCAL_PORT -> $ID:$PORT  (Ctrl+C to close)"
aws ssm start-session --target "$ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters "portNumber=$PORT,localPortNumber=$LOCAL_PORT"
