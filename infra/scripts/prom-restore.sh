#!/bin/bash
# Load a benchmark's Prometheus metrics (saved to s3://<bucket>/prometheus/ when it ended, see dashboard-be
# routes/generator.py) into the Prometheus of the running stack-node, so Grafana shows that run again.
#   prom-restore.sh            list the saved snapshots
#   prom-restore.sh <name>     restore one, e.g. 20261130T115941Z.tar.gz; Grafana: set the time range to that run
# Needs AWS_PROFILE; runs on the node through SSM. Prometheus restarts (a few seconds without metrics).
set -euo pipefail
REGION="ap-southeast-1"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="fraud-detection-$ACCOUNT"

if [ $# -eq 0 ]; then
  aws s3 ls "s3://$BUCKET/prometheus/" --region "$REGION"
  exit 0
fi

ID="$(aws ec2 describe-instances --region "$REGION" \
  --filters Name=tag:Project,Values=fraud-detection Name=tag:Role,Values=stack Name=instance-state-name,Values=running \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)"
[ "$ID" != "None" ] || { echo "no running stack-node: start one with up.sh stack"; exit 1; }

# the snapshot's blocks go next to the node's own (Prometheus merges overlapping blocks); 65534 = Prometheus' user
SCRIPT="set -e
aws s3 cp s3://$BUCKET/prometheus/$1 /tmp/prom-snapshot.tar.gz --region $REGION --only-show-errors
cd /opt/fraud
docker compose --env-file /etc/fraud/instance.env stop prometheus
docker run --rm -v fraud_prometheus-data:/prometheus -v /tmp/prom-snapshot.tar.gz:/in.tar.gz:ro alpine \
  sh -c 'tar xzf /in.tar.gz -C /prometheus && chown -R 65534:65534 /prometheus'
docker compose --env-file /etc/fraud/instance.env start prometheus
rm /tmp/prom-snapshot.tar.gz
echo restored $1"
COMMAND="$(aws ssm send-command --region "$REGION" --instance-ids "$ID" --document-name AWS-RunShellScript \
  --parameters "$(python3 -c 'import json,sys; print(json.dumps({"commands": [sys.argv[1]]}))' "$SCRIPT")" \
  --query Command.CommandId --output text)"
echo "restoring $1 on $ID..."
aws ssm wait command-executed --region "$REGION" --command-id "$COMMAND" --instance-id "$ID" || true
aws ssm get-command-invocation --region "$REGION" --command-id "$COMMAND" --instance-id "$ID" \
  --query '[Status,StandardOutputContent,StandardErrorContent]' --output text
