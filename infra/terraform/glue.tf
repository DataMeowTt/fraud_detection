# Only the database: the Iceberg tables are created by DDL alongside the code that writes them.

resource "aws_glue_catalog_database" "fraud" {
  name         = "fraud"
  description  = "Iceberg tables of the fraud detection platform"
  location_uri = "s3://${aws_s3_bucket.data.bucket}/warehouse/fraud.db"
}

# Batch layer: Silver (Spark) and Gold (dbt on Athena), both Iceberg under warehouse/.
resource "aws_glue_catalog_database" "batch" {
  for_each     = toset(["fraud_silver", "fraud_gold"])
  name         = each.key
  description  = each.key == "fraud_silver" ? "Cleaned, joined transactions (batch Silver)" : "Marts and daily report (batch Gold), shown by the dashboard's Batch / Gold tab"
  location_uri = "s3://${aws_s3_bucket.data.bucket}/warehouse/${each.key}.db"
}
