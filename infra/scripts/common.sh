# Shared by up.sh / down.sh / tunnel.sh. Needs AWS_PROFILE (or the default profile) and an
# initialised infra/terraform.
set -euo pipefail

TF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../terraform" && pwd)"
PROJECT="fraud-detection"

tf_out() {
  terraform -chdir="$TF_DIR" output -raw "$1"
}

REGION="$(tf_out region)"
export AWS_REGION="$REGION"

# Instance id of a running/pending node of the given role ("" if none)
instance_id() {
  aws ec2 describe-instances \
    --filters "Name=tag:Project,Values=$PROJECT" "Name=tag:Role,Values=$1" \
              "Name=instance-state-name,Values=pending,running" \
    --query 'Reservations[].Instances[].InstanceId' --output text
}
