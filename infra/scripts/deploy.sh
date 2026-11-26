#!/bin/bash
# Upload a node's deployment folder to s3://<bucket>/deploy/<role>/. Every node launched afterwards pulls it
# into /opt/fraud at boot and starts it (start.sh if present, else docker compose up -d with
# /etc/fraud/instance.env). With --apply, a node that is already running pulls and restarts it now.
#
#   deploy.sh <stack|batch> <dir> [--apply]
#   e.g. deploy.sh stack real-time/infra/aws --apply
source "$(dirname "$0")/common.sh"

ROLE="${1:?usage: deploy.sh <stack|batch> <dir> [--apply]}"
DIR="${2:?usage: deploy.sh <stack|batch> <dir> [--apply]}"
APPLY="${3:-}"
[ -d "$DIR" ] || { echo "not a directory: $DIR"; exit 1; }
[ -f "$DIR/docker-compose.yml" ] || [ -f "$DIR/start.sh" ] || { echo "$DIR has neither docker-compose.yml nor start.sh"; exit 1; }

DEST="s3://$(tf_out bucket)/deploy/$ROLE/"
echo "Uploading $DIR -> $DEST"
aws s3 sync "$DIR" "$DEST" --delete --exclude ".DS_Store" --exclude "*/.DS_Store"

[ "$APPLY" = "--apply" ] || { echo "Uploaded. Nodes started from now on pick it up at boot."; exit 0; }

ID="$(instance_id "$ROLE")"
[ -n "$ID" ] || { echo "$ROLE is not running: uploaded only, it deploys at the next up.sh"; exit 0; }

echo "Redeploying on $ID..."
CMD=$(aws ssm send-command --instance-ids "$ID" --document-name AWS-RunShellScript \
  --parameters 'commands=["/usr/local/bin/fraud-deploy"]' --query 'Command.CommandId' --output text)
aws ssm wait command-executed --command-id "$CMD" --instance-id "$ID" || true
aws ssm get-command-invocation --command-id "$CMD" --instance-id "$ID" \
  --query '[Status,StandardOutputContent,StandardErrorContent]' --output text
