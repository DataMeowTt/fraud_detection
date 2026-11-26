#!/bin/bash
# Launch a node from its launch template.
#   up.sh stack [--hours N] [--on-demand]   default: Spot, 4 h TTL
#   up.sh batch [--hours N] [--on-demand] [--date YYYY-MM-DD] [--keep]
#       runs fraud_daily for --date (default: yesterday, Vietnam time) and powers off when it ends,
#       unless --keep (then it stays up until its TTL, e.g. to look at Airflow with tunnel.sh airflow)
# For stack it also opens the Kafka EXTERNAL port to this machine's current public IP.
source "$(dirname "$0")/common.sh"

ROLE="${1:?usage: up.sh <stack|batch> [--hours N] [--on-demand] [--date YYYY-MM-DD] [--keep]}"
shift
HOURS=4
SPOT=true
EXTRA_TAGS=""
while [ $# -gt 0 ]; do
  case "$1" in
    --hours) HOURS="$2"; shift 2 ;;
    --on-demand) SPOT=false; shift ;;
    --date) EXTRA_TAGS="$EXTRA_TAGS,{Key=BatchDate,Value=$2}"; shift 2 ;;
    --keep) EXTRA_TAGS="$EXTRA_TAGS,{Key=KeepAlive,Value=true}"; shift ;;
    *) echo "unknown option: $1"; exit 1 ;;
  esac
done

EXISTING="$(instance_id "$ROLE")"
if [ -n "$EXISTING" ]; then
  echo "$ROLE is already running: $EXISTING"
  exit 0
fi

MARKET=()
if $SPOT; then
  MARKET=(--instance-market-options '{"MarketType":"spot","SpotOptions":{"SpotInstanceType":"one-time","InstanceInterruptionBehavior":"terminate"}}')
fi

TAGS="ResourceType=instance,Tags=[{Key=Name,Value=$PROJECT-$ROLE},{Key=Project,Value=$PROJECT},{Key=Role,Value=$ROLE},{Key=TTLHours,Value=$HOURS}$EXTRA_TAGS]"

echo "Launching $ROLE (spot=$SPOT, ttl=${HOURS}h)..."
ID=$(aws ec2 run-instances \
  --launch-template "LaunchTemplateName=$PROJECT-$ROLE,Version=\$Latest" \
  --tag-specifications "$TAGS" \
  ${MARKET[@]+"${MARKET[@]}"} \
  --query 'Instances[0].InstanceId' --output text)
aws ec2 wait instance-running --instance-ids "$ID"

read -r PUBLIC_IP PRIVATE_IP < <(aws ec2 describe-instances --instance-ids "$ID" \
  --query 'Reservations[0].Instances[0].[PublicIpAddress,PrivateIpAddress]' --output text)

if [ "$ROLE" = "stack" ]; then
  SG="$(tf_out security_group_id)"
  PORT="$(tf_out kafka_external_port)"
  MY_IP="$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')"
  aws ec2 authorize-security-group-ingress --group-id "$SG" \
    --ip-permissions "IpProtocol=tcp,FromPort=$PORT,ToPort=$PORT,IpRanges=[{CidrIp=$MY_IP/32,Description=operator-kafka}]" \
    >/dev/null 2>&1 || echo "  (rule for $MY_IP already present)"
  echo "  Kafka EXTERNAL: $PUBLIC_IP:$PORT (open to $MY_IP)"
fi

echo "  instance: $ID  public: $PUBLIC_IP  private: $PRIVATE_IP"
echo "  shell:    aws ssm start-session --target $ID"
echo "  cloud-init takes ~1-2 min; ready when /etc/fraud/READY exists. Terminates itself after ${HOURS}h."
