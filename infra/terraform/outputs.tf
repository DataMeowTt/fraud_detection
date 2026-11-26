output "region" {
  value = var.aws_region
}

output "bucket" {
  value = aws_s3_bucket.data.bucket
}

output "warehouse" {
  value = "s3://${aws_s3_bucket.data.bucket}/warehouse"
}

output "glue_database" {
  value = aws_glue_catalog_database.fraud.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.fraud.name
}

output "ecr_registry" {
  value = local.ecr_registry
}

output "ecr_repositories" {
  value = { for k, r in aws_ecr_repository.repo : k => r.repository_url }
}

output "launch_templates" {
  value = { for k, lt in aws_launch_template.node : k => lt.name }
}

output "private_ips" {
  value = { stack = var.stack_private_ip, batch = var.batch_private_ip }
}

output "security_group_id" {
  value = aws_security_group.stack.id
}

output "kafka_external_port" {
  value = var.kafka_external_port
}

output "local_role_arn" {
  value = aws_iam_role.local.arn
}

# GitHub repository variable AWS_ROLE_ARN (CD, .github/workflows/cd.yml)
output "github_role_arn" {
  value = aws_iam_role.github.arn
}

output "ssm_parameters" {
  value = [for p in aws_ssm_parameter.secret : p.name]
}

output "batch_glue_databases" {
  value = [for d in aws_glue_catalog_database.batch : d.name]
}

output "batch_athena_workgroups" {
  value = { for k, w in aws_athena_workgroup.batch : k => w.name }
}

output "powerbi_user" {
  value = aws_iam_user.powerbi.name
}
