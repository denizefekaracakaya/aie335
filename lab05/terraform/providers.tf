# Which providers this configuration needs, and how to reach AWS.
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"   # downloaded by terraform init
      version = "~> 5.0"          # 5.x: works with moto (6.x reads tags through S3 Control)
    }
  }
}

provider "aws" {
  region = var.region

  # simulated AWS only: every service we use goes to moto, with fake keys
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  s3_use_path_style           = true
  endpoints {
    s3  = var.aws_endpoint
    sts = var.aws_endpoint
  }
}
