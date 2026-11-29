terraform {
  required_version = ">= 1.10" # S3 backend native locking (use_lockfile)
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }

  # State lives in the bootstrap bucket (infra/bootstrap). Backend blocks can't use variables, so
  # the bucket name comes from backend.hcl: terraform init -backend-config=backend.hcl
  backend "s3" {
    key          = "web/terraform.tfstate"
    region       = "eu-west-2"
    encrypt      = true
    use_lockfile = true # a lock object next to the state stops two applies running at once
  }
}

locals {
  tags = { project = "boiler-room-analytics", stack = "web", managed-by = "terraform" }
}

provider "aws" {
  region = "eu-west-2" # London: the S3 bucket (CloudFront itself is global)
  default_tags {
    tags = local.tags
  }
}

# CloudFront only accepts ACM certificates from us-east-1, whatever region the rest is in.
provider "aws" {
  alias  = "us_east_1"
  region = "us-east-1"
  default_tags {
    tags = local.tags
  }
}
