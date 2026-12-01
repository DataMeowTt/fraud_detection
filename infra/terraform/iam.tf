# One instance role per launch template, plus "fraud-local" that the laptop assumes to upload the
# account pool and the model. All S3 access is limited to this project's bucket prefixes.

locals {
  bucket_arn = aws_s3_bucket.data.arn
  glue_arns = [
    "arn:aws:glue:${var.aws_region}:${local.account_id}:catalog",
    "arn:aws:glue:${var.aws_region}:${local.account_id}:database/${aws_glue_catalog_database.fraud.name}",
    "arn:aws:glue:${var.aws_region}:${local.account_id}:table/${aws_glue_catalog_database.fraud.name}/*",
  ]
  ssm_param_arn = "arn:aws:ssm:${var.aws_region}:${local.account_id}:parameter/${var.project}/*"
  athena_arns = [
    aws_athena_workgroup.fraud.arn,
    "arn:aws:athena:${var.aws_region}:${local.account_id}:datacatalog/AwsDataCatalog",
  ]
  athena_actions = [
    "athena:StartQueryExecution", "athena:StopQueryExecution", "athena:GetQueryExecution",
    "athena:GetQueryResults", "athena:GetQueryRuntimeStatistics", "athena:GetWorkGroup",
    "athena:GetDataCatalog", "athena:ListDatabases", "athena:GetDatabase",
    "athena:ListTableMetadata", "athena:GetTableMetadata",
  ]
}

data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

# ── stack-node: Kafka, Flink, Redis, dashboard, Grafana (both query through Athena) ───────────
data "aws_iam_policy_document" "stack" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }
  statement {
    sid     = "ReadWriteTablesFlinkStateAthenaResults"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [
      "${local.bucket_arn}/warehouse/*", "${local.bucket_arn}/flink/*", "${local.bucket_arn}/athena-results/*",
    ]
  }
  statement {
    sid       = "PrometheusSnapshots" # a finished benchmark's metrics (dashboard-be), restored by prom-restore.sh
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${local.bucket_arn}/prometheus/*"]
  }
  statement {
    sid       = "AthenaQueries"
    actions   = local.athena_actions
    resources = local.athena_arns
  }
  statement {
    sid       = "AthenaListWorkGroups"
    actions   = ["athena:ListWorkGroups", "athena:ListDataCatalogs"]
    resources = ["*"]
  }
  statement {
    sid       = "ReadInputs"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/models/*", "${local.bucket_arn}/seed/*", "${local.bucket_arn}/deploy/stack/*"]
  }
  # dashboard tab Batch / Gold: the batch's Gold marts (data under warehouse/, already readable) and its reports
  statement {
    sid       = "ReadBatchReports"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/reports/daily/*"]
  }
  statement {
    sid     = "GlueGoldRead"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${var.aws_region}:${local.account_id}:database/${aws_glue_catalog_database.batch["fraud_gold"].name}",
      "arn:aws:glue:${var.aws_region}:${local.account_id}:table/${aws_glue_catalog_database.batch["fraud_gold"].name}/*",
    ]
  }
  statement {
    sid = "GlueTables"
    actions = [
      "glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:GetPartition", "glue:GetPartitions", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
    ]
    resources = local.glue_arns
  }
  statement {
    sid       = "ReadSecrets"
    actions   = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [local.ssm_param_arn]
  }
  # a finished Benchmark 6h starts the batch-node for its day(s) (dashboard/BE/routes/generator.py), like the
  # nightly schedule does (scheduler.tf)
  statement {
    sid       = "LaunchBatchNode"
    actions   = ["ec2:RunInstances", "ec2:CreateTags", "ec2:DescribeInstances"]
    resources = ["*"]
  }
  statement {
    sid       = "PassBatchRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.node["batch"].arn]
  }
}

# ── batch-node: Bronze compaction + Silver (Spark), Gold (dbt on Athena), daily report ───────────
locals {
  batch_databases = concat([aws_glue_catalog_database.fraud.name], [for d in aws_glue_catalog_database.batch : d.name])
  batch_glue_arns = concat(
    ["arn:aws:glue:${var.aws_region}:${local.account_id}:catalog"],
    flatten([for db in local.batch_databases : [
      "arn:aws:glue:${var.aws_region}:${local.account_id}:database/${db}",
      "arn:aws:glue:${var.aws_region}:${local.account_id}:table/${db}/*",
    ]]),
  )
}

data "aws_iam_policy_document" "batch" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }
  statement {
    sid     = "ReadWriteWarehouseResultsReportsLogs"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [
      "${local.bucket_arn}/warehouse/*", "${local.bucket_arn}/athena-results/*",
      "${local.bucket_arn}/reports/*", "${local.bucket_arn}/batch-logs/*",
    ]
  }
  statement {
    sid       = "ReadInputs"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/models/*", "${local.bucket_arn}/seed/*", "${local.bucket_arn}/deploy/batch/*"]
  }
  statement {
    sid       = "GlueTables"
    actions   = ["glue:GetCatalog", "glue:*Database*", "glue:*Table*", "glue:*Partition*"]
    resources = local.batch_glue_arns
  }
  statement {
    sid       = "AthenaDbt"
    actions   = local.athena_actions
    resources = [aws_athena_workgroup.batch["dbt"].arn, local.athena_arns[1]]
  }
  statement {
    sid       = "EmailOutcome"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.notify.arn]
  }
  statement {
    sid       = "AthenaListWorkGroups"
    actions   = ["athena:ListWorkGroups", "athena:ListDataCatalogs"]
    resources = ["*"]
  }
  statement {
    sid       = "ReadSecrets"
    actions   = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [local.ssm_param_arn]
  }
}

resource "aws_iam_role" "node" {
  for_each           = toset(["stack", "batch"])
  name               = "${var.project}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy" "node" {
  for_each = {
    stack = data.aws_iam_policy_document.stack.json
    batch = data.aws_iam_policy_document.batch.json
  }
  name   = "${var.project}-${each.key}"
  role   = aws_iam_role.node[each.key].id
  policy = each.value
}

resource "aws_iam_role_policy_attachment" "ssm_core" {
  for_each   = aws_iam_role.node
  role       = each.value.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy_attachment" "ecr_pull" {
  for_each   = aws_iam_role.node
  role       = each.value.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_instance_profile" "node" {
  for_each = aws_iam_role.node
  name     = each.value.name
  role     = each.value.name
}

# ── fraud-local: assumed from the laptop (any principal of this account allowed to sts:AssumeRole) ──
# Uploads seed/ and models/, and runs the reports (latency, fraud_eval, benchmark) through Athena.
data "aws_iam_policy_document" "local_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account_id}:root"]
    }
  }
}

data "aws_iam_policy_document" "local" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
  }
  statement {
    sid       = "UploadInputs"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${local.bucket_arn}/seed/*", "${local.bucket_arn}/models/*", "${local.bucket_arn}/deploy/*"]
  }
  statement {
    sid       = "ReadTables"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/warehouse/*"]
  }
  statement {
    sid       = "AthenaResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${local.bucket_arn}/athena-results/*"]
  }
  statement {
    sid = "GlueRead"
    actions = [
      "glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:GetPartition", "glue:GetPartitions",
    ]
    resources = local.glue_arns
  }
  statement {
    sid       = "AthenaQueries"
    actions   = local.athena_actions
    resources = local.athena_arns
  }
}

resource "aws_iam_role" "local" {
  name                 = "${var.project}-local"
  assume_role_policy   = data.aws_iam_policy_document.local_assume.json
  max_session_duration = 43200
}

resource "aws_iam_role_policy" "local" {
  name   = "${var.project}-local"
  role   = aws_iam_role.local.id
  policy = data.aws_iam_policy_document.local.json
}

# EC2 creates this role on an account's first Spot launch, which needs iam:CreateServiceLinkedRole: the stack-node
# (a finished benchmark starts a Spot batch-node) doesn't have it, so a fresh account gets it here.
resource "aws_iam_service_linked_role" "spot" {
  aws_service_name = "spot.amazonaws.com"
}
