#!/bin/bash
# Terminate nodes.
#   down.sh          stack and batch
#   down.sh stack
source "$(dirname "$0")/common.sh"

[ $# -gt 0 ] || set -- stack batch
ROLES=("$@")

for ROLE in "${ROLES[@]}"; do
  ID="$(instance_id "$ROLE")"
  if [ -z "$ID" ]; then
    echo "$ROLE: not running"
    continue
  fi
  echo "$ROLE: terminating $ID..."
  aws ec2 terminate-instances --instance-ids $ID >/dev/null
  aws ec2 wait instance-terminated --instance-ids $ID
  echo "$ROLE: terminated"
done
