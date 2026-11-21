# ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
# The root module's input variables. Values come from terraform.tfvars, or the default.
variable "project" {
  type        = string
  description = "denizefekaracakaya"
  default     = "aie335"
}

variable "region" {
  type        = string
  description = "AWS region"
  default     = "us-east-1"
}

variable "aws_endpoint" {
  type        = string
  description = "Address of the simulated AWS (moto)"
  default     = "http://127.0.0.1:5001"
}

variable "owner" {
  type        = string
  description = "Who owns the resources: your GitHub user name"
}
