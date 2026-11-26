#!/bin/bash
# Run by /usr/local/bin/fraud-deploy (root) from /opt/fraud, at boot and on `deploy.sh stack <dir> --apply`.
set -euo pipefail
cd "$(dirname "$0")"
set -a; source /etc/fraud/instance.env; set +a

# Grafana admin password: SSM SecureString -> file mounted into the container (GF_SECURITY_ADMIN_PASSWORD__FILE)
mkdir -p secrets
chmod 700 secrets
aws ssm get-parameter --region "$AWS_REGION" --with-decryption --name /fraud-detection/grafana-admin-password \
  --query Parameter.Value --output text > secrets/grafana-admin-password
chmod 644 secrets/grafana-admin-password  # the dir stays root-only; Grafana (uid 472) reads the mounted file

# pull first: `up -d` alone keeps a cached :latest, so a redeploy would not pick up images pushed by CI
docker compose --env-file /etc/fraud/instance.env pull --quiet --ignore-pull-failures
docker compose --env-file /etc/fraud/instance.env up -d
