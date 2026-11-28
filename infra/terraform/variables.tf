variable "aws_region" {
  type    = string
  default = "ap-southeast-1"
}

variable "aws_profile" {
  type        = string
  description = "AWS CLI profile used by Terraform"
}

variable "project" {
  type    = string
  default = "fraud-detection"
}

variable "availability_zone" {
  type    = string
  default = "ap-southeast-1a"
}

variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"
}

variable "subnet_cidr" {
  type    = string
  default = "10.20.1.0/24"
}

# Fixed private IPs: kept by the launch templates, so .env files can hard-code them.
variable "stack_private_ip" {
  type    = string
  default = "10.20.1.10"
}

variable "batch_private_ip" {
  type    = string
  default = "10.20.1.13"
}

variable "stack_instance_type" {
  type    = string
  default = "m7g.2xlarge"
}

variable "batch_instance_type" {
  type    = string
  default = "r7g.2xlarge"
}

variable "stack_volume_gb" {
  type    = number
  default = 40
}

variable "batch_volume_gb" {
  type    = number
  default = 40
}

# Hours before an instance terminates itself, unless up.sh --hours overrides it.
variable "default_ttl_hours" {
  type    = number
  default = 4
}

variable "kafka_external_port" {
  type    = number
  default = 9094
}

variable "athena_bytes_scanned_cutoff_gb" {
  type        = number
  default     = 2
  description = "Max data a single Athena query may scan before it is cancelled"
}

variable "budget_limit_usd" {
  type    = number
  default = 20
}

variable "budget_emails" {
  type        = list(string)
  description = "Recipients of the monthly budget alerts"
  validation {
    condition     = length(var.budget_emails) > 0
    error_message = "Set at least one email in budget_emails."
  }
}

variable "compose_version" {
  type    = string
  default = "v2.29.7"
}

variable "athena_dbt_cutoff_gb" {
  type        = number
  default     = 50
  description = "Max data one dbt (batch Gold) query may scan"
}


# Nightly batch run: EventBridge Scheduler launches the batch-node, which processes yesterday and terminates.
# Off by default: enable once the batch image and deploy/batch/ are uploaded, or the node boots for nothing.
variable "batch_schedule_enabled" {
  type    = bool
  default = false
}

variable "batch_schedule_cron" {
  type        = string
  default     = "cron(30 0 * * ? *)"
  description = "When the nightly batch-node starts, in Asia/Ho_Chi_Minh time"
}

variable "batch_ttl_hours" {
  type        = number
  default     = 3
  description = "Safety TTL of the scheduled batch-node (it normally powers off when the DAG ends)"
}

# CI/CD (github.tf): the repository whose main branch may deploy, as GitHub writes it in the OIDC "sub" claim:
# owner@<owner id>/name@<repository id> (the ids don't change on a rename; seen in CloudTrail AssumeRoleWithWebIdentity)
variable "github_repo" {
  type        = string
  default     = "DataMeowTt@169423503/fraud_detection@1302444710"
  description = "Repository allowed to assume the CI/CD role (main branch only), as in the OIDC sub claim"
}

# Recipients of the email sent when a benchmark's automatic batch run ends (sns.tf)
variable "notify_emails" {
  type        = list(string)
  default     = []
  description = "Emails subscribed to the batch notification topic (each confirms once)"
}
