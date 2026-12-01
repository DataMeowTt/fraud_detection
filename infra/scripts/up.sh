#!/bin/bash
# Launch a node from its launch template.
#   up.sh stack [--hours N] [--on-demand]   default: Spot, 4 h TTL
#   up.sh batch [--hours N] [--on-demand] [--date YYYY-MM-DD[,YYYY-MM-DD...]] [--until ISO-TIMESTAMP] [--keep] [--notify]
#       runs fraud_daily for --date (default: yesterday, Vietnam time) and powers off when it ends,
#       unless --keep (then it stays up until its TTL, e.g. to look at Airflow with tunnel.sh airflow);
#       several comma-separated dates run one after the other; --notify emails the outcome (SNS, sns.tf);
#       --until extends the day past midnight up to that time (a benchmark run that crossed midnight)
# No inbound port is opened: the generator runs on the stack-node (dashboard), the UIs go through tunnel.sh.
source "$(dirname "$0")/common.sh"

ROLE="${1:?usage: up.sh <stack|batch> [--hours N] [--on-demand] [--date YYYY-MM-DD[,...]] [--keep] [--notify]}"
shift
HOURS=4
SPOT=true
EXTRA_TAGS=""
while [ $# -gt 0 ]; do
  case "$1" in
    --hours) HOURS="$2"; shift 2 ;;
    --on-demand) SPOT=false; shift ;;
    --date) EXTRA_TAGS="$EXTRA_TAGS,{Key=BatchDate,Value=${2//,/ }}"; shift 2 ;;   # tag values hold no comma here
    --until) EXTRA_TAGS="$EXTRA_TAGS,{Key=BatchUntil,Value=$2}"; shift 2 ;;
    --keep) EXTRA_TAGS="$EXTRA_TAGS,{Key=KeepAlive,Value=true}"; shift ;;
    --notify) EXTRA_TAGS="$EXTRA_TAGS,{Key=Notify,Value=true}"; shift ;;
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

echo "  instance: $ID  public: $PUBLIC_IP  private: $PRIVATE_IP"
echo "  shell:    aws ssm start-session --target $ID"
echo "  cloud-init takes ~1-2 min; ready when /etc/fraud/READY exists. Terminates itself after ${HOURS}h."
