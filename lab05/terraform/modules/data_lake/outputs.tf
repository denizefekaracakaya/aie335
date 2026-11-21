# ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
# The module's outputs: the root module reads them as module.data_lake.<name>.
output "bucket_name" {
  value = aws_s3_bucket.data_lake.bucket
}

output "bucket_arn" {
  value = aws_s3_bucket.data_lake.arn   # ✏️ TODO 1: the arn attribute of the bucket
}
