# ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
# A data source reads something that already exists: here, who we are on AWS (the account ID).
data "aws_caller_identity" "current" {}

# The data lake, built by our own module (modules/data_lake).
module "data_lake" {
  source     = "./modules/data_lake"
  project    = var.project
  account_id = data.aws_caller_identity.current.account_id     # ✏️ TODO 1: the account_id attribute of the data source above
  owner      = var.owner
}
