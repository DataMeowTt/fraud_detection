# AWS infrastructure

Terraform for the AWS deployment (ap-southeast-1, one AZ) and scripts that start / stop the nodes.
Nothing runs while no node is up: only S3, ECR and the Terraform state bucket are billed.

```
terraform/bootstrap/   S3 bucket holding the Terraform state (apply once)
terraform/             VPC, SG, S3 data bucket, Glue database, IAM, ECR, launch templates, SSM secrets, budget
scripts/up.sh          launch stack / batch from its launch template (Spot by default, self-terminates after --hours)
scripts/down.sh        terminate nodes, close the Kafka operator rule
scripts/deploy.sh      upload a node's docker-compose folder to S3 (deploy/<role>/); nodes start it at boot
scripts/tunnel.sh      SSM port-forward of a stack-node UI to localhost
```

| Node | Type | Runs |
|---|---|---|
| stack (10.20.1.10) | m7g.2xlarge | Kafka, Flink, Redis, dlq-tool, dashboard, Grafana, Prometheus |
| batch (10.20.1.13) | r7g.2xlarge | Airflow + Spark (manual runs) |

S3 bucket `fraud-detection-<account_id>`: `warehouse/` (Iceberg, Glue database `fraud`), `flink/`, `models/`, `seed/`,
`athena-results/`. The dashboard, Grafana and the reports query the Iceberg tables through the Athena workgroup
`fraud-detection`, which cancels any query scanning more than `athena_bytes_scanned_cutoff_gb` (2 GB).

## First setup

```bash
export AWS_PROFILE=<your profile>

cd infra/terraform/bootstrap
terraform init && terraform apply -var aws_profile=$AWS_PROFILE      # prints state_bucket

cd ..
cp backend.hcl.example backend.hcl            # fill bucket + profile
cp terraform.tfvars.example terraform.tfvars  # fill aws_profile + budget_emails
terraform init -backend-config=backend.hcl
terraform plan
terraform apply
```

Local tools: AWS CLI v2, Terraform >= 1.10, [session-manager-plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html).

## Daily use

```bash
infra/scripts/deploy.sh stack <dir>            # once per config change: <dir> holds docker-compose.yml (+ configs, optional start.sh)
infra/scripts/up.sh stack                      # Spot, terminates itself after 4 h; pulls deploy/stack/ and starts it at boot
infra/scripts/up.sh stack --hours 26 --on-demand   # the 24 h benchmark
aws ssm start-session --target <instance-id>   # shell; app config in /etc/fraud/instance.env
infra/scripts/tunnel.sh grafana                # http://localhost:3000
infra/scripts/deploy.sh stack <dir> --apply    # redeploy on the running node (over SSM)
infra/scripts/down.sh
```

At boot a node writes `/etc/fraud/instance.env`, then `/usr/local/bin/fraud-deploy` copies `deploy/<role>/` to
`/opt/fraud` and runs `start.sh` if present, else `docker compose --env-file /etc/fraud/instance.env up -d`.
Result in `/etc/fraud/DEPLOYED` or `/etc/fraud/DEPLOY_FAILED`, log in `/var/log/fraud-deploy.log`.

Instance roles reach S3 / Glue / ECR / SSM without keys. The laptop uploads `seed/` and `models/` by
assuming `fraud-detection-local` (`terraform output local_role_arn`). Generated passwords:
`aws ssm get-parameter --with-decryption --name /fraud-detection/<name>`.
