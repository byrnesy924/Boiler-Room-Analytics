output "site_url" {
  value = var.domain_name == null ? "https://${aws_cloudfront_distribution.site.domain_name}" : "https://${var.domain_name}"
}

# The next three go into GitHub (repository variables of the production environment) and are
# read by the deploy scripts. None is secret.
output "bucket" {
  value = aws_s3_bucket.site.bucket
}

output "distribution_id" {
  value = aws_cloudfront_distribution.site.id
}

output "deploy_role_arn" {
  value = aws_iam_role.deploy.arn
}
