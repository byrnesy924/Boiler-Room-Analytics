variable "domain_name" {
  type        = string
  default     = null
  description = "Custom domain (e.g. a .co.uk once bought). Null: serve on the CloudFront default *.cloudfront.net address. Needs a Route 53 hosted zone for it."
}

variable "chat_api_origin" {
  type        = string
  default     = ""
  description = "Origin of the chat API (stage 7), e.g. https://xyz.lambda-url.eu-west-2.on.aws. Added to the CSP connect-src."
}

variable "github_repository" {
  type        = string
  default     = "byrnesy924/Boiler-Room-Analytics"
  description = "owner/name of the repository allowed to deploy."
}

variable "github_environment" {
  type        = string
  default     = "production"
  description = "GitHub Actions environment the deploy job runs in; only it can assume the deploy role."
}

variable "create_github_oidc_provider" {
  type        = bool
  default     = true
  description = "The GitHub OIDC provider is one per AWS account. Set false if the account already has it."
}
