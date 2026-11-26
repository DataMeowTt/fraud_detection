# Query engine over the Iceberg tables (Glue database "fraud") for the dashboard, Grafana and the
# reports. Every query must run in this workgroup: it caps the bytes a single query may scan, so a
# whole-table query fails instead of being billed. Results land in s3://<bucket>/athena-results/
# (expired after 1 day by the bucket lifecycle).

resource "aws_athena_workgroup" "fraud" {
  name          = var.project
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff_gb * 1024 * 1024 * 1024

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# Batch Gold (dbt) and Power BI get their own workgroups: dbt scans a whole Silver day per model (up to a
# few GB on a 24 h benchmark day), Power BI only reads the small Gold marts.
resource "aws_athena_workgroup" "batch" {
  for_each = {
    dbt = var.athena_dbt_cutoff_gb
    bi  = var.athena_bi_cutoff_gb
  }
  name          = "${var.project}-${each.key}"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = each.value * 1024 * 1024 * 1024

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data.bucket}/athena-results/${each.key}/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
