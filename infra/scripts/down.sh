#!/bin/bash
# Terminate nodes and close the operator Kafka rule.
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

if [[ " ${ROLES[*]} " == *" stack "* ]]; then
  SG="$(tf_out security_group_id)"
  RULES=$(aws ec2 describe-security-group-rules --filters "Name=group-id,Values=$SG" \
    --query "SecurityGroupRules[?Description=='operator-kafka'].SecurityGroupRuleId" --output text)
  if [ -n "$RULES" ]; then
    aws ec2 revoke-security-group-ingress --group-id "$SG" --security-group-rule-ids $RULES >/dev/null
    echo "closed Kafka operator rule(s): $RULES"
  fi
fi
