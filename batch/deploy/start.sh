#!/bin/bash
# batch-node entry point (run as root by /usr/local/bin/fraud-deploy at boot, or by deploy.sh --apply):
# start Airflow, then run the day's DAG in the background (run.sh), which powers the node off at the end.
set -euo pipefail
cd "$(dirname "$0")"

mkdir -p logs && chown -R 50000:0 logs     # airflow user of the image
[ -f .jwt-secret ] || openssl rand -hex 32 > .jwt-secret
export AIRFLOW_JWT_SECRET="$(cat .jwt-secret)"

# pull first: `up -d` alone keeps a cached :latest (matters when the node is kept alive and redeployed)
docker compose --env-file /etc/fraud/instance.env pull --quiet --ignore-pull-failures
docker compose --env-file /etc/fraud/instance.env up -d

if systemctl is-active --quiet fraud-batch-run; then
  echo "fraud-batch-run already running"
else
  systemd-run --unit fraud-batch-run --collect /bin/bash "$PWD/run.sh"
  echo "started fraud-batch-run (journalctl -u fraud-batch-run -f)"
fi
