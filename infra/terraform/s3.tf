# One bucket, split by prefix:
#   warehouse/fraud.db/<table>/   Iceberg tables (Glue database "fraud")
#   flink/checkpoints/            Flink checkpoints (expire after 3 days)
#   flink/savepoints/
#   models/                       XGBoost model
#   seed/                         account pool and other inputs uploaded from the laptop
#   deploy/<role>/                docker-compose.yml + configs a node pulls and starts at boot (scripts/deploy.sh)
#   athena-results/               Athena query results (expire after 1 day)
# Iceberg data files are removed by expire_snapshots / remove_orphan_files, never by lifecycle rules.

resource "aws_s3_bucket" "data" {
  bucket = local.bucket_name
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "expire-flink-checkpoints"
    status = "Enabled"
    filter {
      prefix = "flink/checkpoints/"
    }
    expiration {
      days = 3
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 1
    }
  }

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }
  }
}
