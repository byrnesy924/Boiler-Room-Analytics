# Data pipeline: the private bucket (web-state/ now; silver/ and bronze/ later) and, in later
# phases, the scraper and pipeline resources. Separate from infra/edge so a site change or
# teardown can never touch the data. (Not named infra/data: `data/` paths are reserved.)
#
#   terraform -chdir=infra/pipeline init "-backend-config=backend.hcl"
#   terraform -chdir=infra/pipeline plan "-out=pipeline.tfplan"

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }

  backend "s3" {
    key          = "pipeline/terraform.tfstate"
    region       = "eu-west-2"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = "eu-west-2" # London
  default_tags {
    tags = { project = "boiler-room-analytics", stack = "pipeline", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "current" {}
