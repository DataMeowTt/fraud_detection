# Nightly batch run: at batch_schedule_cron (Vietnam time) EventBridge Scheduler launches the batch-node
# from its launch template (Spot). The node runs fraud_daily for yesterday (batch/deploy/run.sh) and
# terminates itself; batch_ttl_hours is the safety net. Disabled until batch_schedule_enabled = true.

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "LaunchBatchNode"
    actions   = ["ec2:RunInstances", "ec2:CreateTags"]
    resources = ["*"]
  }
  statement {
    sid       = "PassBatchRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.node["batch"].arn]
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.project}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "${var.project}-scheduler"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "batch_nightly" {
  name                         = "${var.project}-batch-nightly"
  state                        = var.batch_schedule_enabled ? "ENABLED" : "DISABLED"
  schedule_expression          = var.batch_schedule_cron
  schedule_expression_timezone = "Asia/Ho_Chi_Minh"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = "arn:aws:scheduler:::aws-sdk:ec2:runInstances"
    role_arn = aws_iam_role.scheduler.arn
    input = jsonencode({
      LaunchTemplate = { LaunchTemplateName = aws_launch_template.node["batch"].name, Version = "$Latest" }
      MinCount       = 1
      MaxCount       = 1
      InstanceMarketOptions = {
        MarketType  = "spot"
        SpotOptions = { SpotInstanceType = "one-time", InstanceInterruptionBehavior = "terminate" }
      }
      TagSpecifications = [{
        ResourceType = "instance"
        Tags = [
          { Key = "Name", Value = "${var.project}-batch" },
          { Key = "Project", Value = var.project },
          { Key = "Role", Value = "batch" },
          { Key = "TTLHours", Value = tostring(var.batch_ttl_hours) },
        ]
      }]
    })
    retry_policy {
      maximum_retry_attempts = 0
    }
  }
}
