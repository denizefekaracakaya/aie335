# What Terraform prints after apply - and what other tools can read with `terraform output`.
output "data_lake_bucket" {
  description = "Name of the data lake bucket"
  value       = module.data_lake.bucket_name
}

output "data_lake_arn" {
  description = "ARN of the data lake bucket"
  value       = module.data_lake.bucket_arn
}
