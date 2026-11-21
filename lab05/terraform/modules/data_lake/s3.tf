# ✏️ YOUR TURN: 2 places to fill in, marked TODO 1 to TODO 2. Then run the cell.
# The data lake: one bucket, with the zones as prefixes (landing/, bronze/, silver/, gold/).
resource "aws_s3_bucket" "data_lake" {
  bucket        = "${var.project}-${var.account_id}-data-lake"   # ✏️ TODO 1: <project>-<account_id>-data-lake, from var.project and var.account_id
  force_destroy = true                                           # destroy may delete a bucket that has files
  tags = {
    owner = var.owner
    lab   = "lab05"
  }
}

# Keep every version of every file: an overwritten or deleted file can be brought back.
resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"   # ✏️ TODO 2: Enabled or Suspended
  }
}

# Nothing in the lake is ever public.
resource "aws_s3_bucket_public_access_block" "data_lake" {
  bucket                  = aws_s3_bucket.data_lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
