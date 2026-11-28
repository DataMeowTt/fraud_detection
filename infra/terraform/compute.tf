# No instances are managed here: scripts/up.sh launches one from a launch template when needed and
# scripts/down.sh terminates it. The root volume is deleted on termination, so nothing is billed
# while nothing runs. A shutdown from inside the instance (the TTL timer) also terminates it.

data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  nodes = {
    stack = {
      instance_type = var.stack_instance_type
      private_ip    = var.stack_private_ip
      volume_gb     = var.stack_volume_gb
    }
    batch = {
      instance_type = var.batch_instance_type
      private_ip    = var.batch_private_ip
      volume_gb     = var.batch_volume_gb
    }
  }
}

resource "aws_launch_template" "node" {
  for_each = local.nodes

  name                                 = "${var.project}-${each.key}"
  image_id                             = nonsensitive(data.aws_ssm_parameter.al2023_arm64.value)
  instance_type                        = each.value.instance_type
  instance_initiated_shutdown_behavior = "terminate"
  update_default_version               = true

  iam_instance_profile {
    name = aws_iam_instance_profile.node[each.key].name
  }

  network_interfaces {
    subnet_id                   = aws_subnet.public.id
    security_groups             = [aws_security_group.stack.id]
    associate_public_ip_address = true
    private_ip_address          = each.value.private_ip
    delete_on_termination       = true
  }

  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_size           = each.value.volume_gb
      volume_type           = "gp3"
      encrypted             = true
      delete_on_termination = true
    }
  }

  # IMDSv2 only; hop limit 2 so containers on the Docker bridge get the instance role;
  # tags readable from IMDS for TTLHours.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }

  user_data = base64encode(templatefile("${path.module}/user_data.sh.tftpl", {
    role              = each.key
    region            = var.aws_region
    bucket            = aws_s3_bucket.data.bucket
    glue_database     = aws_glue_catalog_database.fraud.name
    athena_workgroup  = aws_athena_workgroup.fraud.name
    ecr_registry      = local.ecr_registry
    compose_version   = var.compose_version
    default_ttl_hours = var.default_ttl_hours
    notify_topic_arn  = aws_sns_topic.notify.arn
  }))

  tag_specifications {
    resource_type = "volume"
    tags          = { Project = var.project, Role = each.key }
  }

  tags = { Role = each.key }
}
