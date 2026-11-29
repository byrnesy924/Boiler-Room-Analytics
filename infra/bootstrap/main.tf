# One-off: the S3 bucket that stores Terraform state for every other stack (infra/web now, the
# data platform later). Chicken and egg: the first apply ran with local state (the bucket didn't
# exist yet), then the state was migrated into the bucket itself (backend block below).
#
#   terraform -chdir=infra/bootstrap init "-backend-config=backend.hcl"
#   terraform -chdir=infra/bootstrap plan "-out=bootstrap.tfplan"
#
# Teardown: move the state back to local first (comment out the backend block,
# `init -migrate-state`), empty the bucket, set prevent_destroy = false, then `terraform destroy`.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }

  # Backend blocks can't use variables, so the bucket name comes from backend.hcl (gitignored;
  # copy backend.hcl.example).
  backend "s3" {
    key          = "bootstrap/terraform.tfstate"
    region       = "eu-west-2"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = "eu-west-2" # London
  default_tags {
    tags = { project = "boiler-room-analytics", stack = "bootstrap", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "state" {
  # Bucket names are global across all AWS accounts: the account id makes it unique.
  bucket = "boiler-room-tfstate-${data.aws_caller_identity.current.account_id}"
  lifecycle {
    prevent_destroy = true # losing state orphans every resource it tracks
  }
}

resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration {
    status = "Enabled" # every state write is kept: a bad apply can be rolled back
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

output "state_bucket" {
  value       = aws_s3_bucket.state.bucket
  description = "Put this in infra/web/backend.hcl"
}
