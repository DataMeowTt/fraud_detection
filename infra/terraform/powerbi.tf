# Power BI Desktop (Windows) reads fraud_gold through the Amazon Athena connector with this IAM user.
# Read-only, Athena workgroup fraud-detection-bi only. The access key is created by hand in the console
# (so it never lands in the Terraform state) and entered in the Athena ODBC DSN.

resource "aws_iam_user" "powerbi" {
  name = "${var.project}-powerbi"
}

data "aws_iam_policy_document" "powerbi" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }
  statement {
    sid       = "ReadGold"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/warehouse/fraud_gold.db/*"]
  }
  statement {
    sid       = "AthenaResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${local.bucket_arn}/athena-results/bi/*"]
  }
  statement {
    sid = "GlueReadGold"
    actions = [
      "glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:GetPartition", "glue:GetPartitions",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:${local.account_id}:catalog",
      aws_glue_catalog_database.batch["fraud_gold"].arn,
      "arn:aws:glue:${var.aws_region}:${local.account_id}:table/fraud_gold/*",
    ]
  }
  statement {
    sid       = "AthenaQueries"
    actions   = local.athena_actions
    resources = [aws_athena_workgroup.batch["bi"].arn, local.athena_arns[1]]
  }
  statement {
    sid       = "AthenaList"
    actions   = ["athena:ListWorkGroups", "athena:ListDataCatalogs"]
    resources = ["*"]
  }
}

resource "aws_iam_user_policy" "powerbi" {
  name   = "${var.project}-powerbi"
  user   = aws_iam_user.powerbi.name
  policy = data.aws_iam_policy_document.powerbi.json
}
