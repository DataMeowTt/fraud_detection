# Only the database: the Iceberg tables are created by DDL alongside the code that writes them.

resource "aws_glue_catalog_database" "fraud" {
  name         = "fraud"
  description  = "Iceberg tables of the fraud detection platform"
  location_uri = "s3://${aws_s3_bucket.data.bucket}/warehouse/fraud.db"
}
