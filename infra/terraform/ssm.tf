# Generated passwords, read on the instances with:
#   aws ssm get-parameter --with-decryption --name /fraud-detection/<name> --query Parameter.Value --output text

locals {
  secrets = ["grafana-admin-password", "airflow-admin-password"]
}

resource "random_password" "secret" {
  for_each = toset(local.secrets)
  length   = 24
  special  = false
}

resource "aws_ssm_parameter" "secret" {
  for_each = random_password.secret
  name     = "/${var.project}/${each.key}"
  type     = "SecureString"
  value    = each.value.result
}
