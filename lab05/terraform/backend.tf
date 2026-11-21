# ✏️ YOUR TURN: 2 places to fill in, marked TODO 1 to TODO 2. Then run the cell.
# Where Terraform keeps its state: a file in an S3 bucket that was made before Terraform
# (on AWS: by an administrator; today: by the notebook, in A5). Values here must be literal,
# because the backend is read before anything else - no variables allowed.
terraform {
  backend "s3" {
    bucket       = "aie335-terraform-state"           # ✏️ TODO 1: the state bucket of A5
    key          = "lab05/terraform.tfstate"              # ✏️ TODO 2: the state file's name in the bucket
    region       = "us-east-1"
    use_lockfile = true                       # a lock file next to the state: one apply at a time

    # simulated AWS only: the address of moto, fake keys, and no checks against Amazon
    endpoints                   = { s3 = "http://127.0.0.1:5001" }
    use_path_style              = true
    access_key                  = "test"
    secret_key                  = "test"
    skip_credentials_validation = true
    skip_requesting_account_id  = true
    skip_metadata_api_check     = true
    skip_region_validation      = true
  }
}
