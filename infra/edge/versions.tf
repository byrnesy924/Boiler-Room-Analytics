# Edge (Cloudflare): DNS for deepsets.io and the R2 bucket that holds published graphs.
# The Worker itself (site + /graph/*) is deployed by wrangler from web/ (`npm run deploy`).
# State still lives in the AWS state bucket, so AWS credentials are needed too.
#
#   $env:CLOUDFLARE_API_TOKEN = "<terraform-edge token>"   # never commit it
#   terraform -chdir=infra/edge init "-backend-config=backend.hcl"
#   terraform -chdir=infra/edge plan "-out=edge.tfplan"

terraform {
  required_version = ">= 1.10"
  required_providers {
    cloudflare = { source = "cloudflare/cloudflare", version = "~> 5.0" }
  }

  backend "s3" {
    key          = "edge/terraform.tfstate"
    region       = "eu-west-2"
    encrypt      = true
    use_lockfile = true
  }
}

# Reads the API token from CLOUDFLARE_API_TOKEN.
provider "cloudflare" {}
