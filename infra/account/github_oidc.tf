# GitHub Actions as an identity provider (OIDC). One per AWS account, so it lives here; the roles
# that trust it live with the resources they grant access to (infra/pipeline: publisher).
#
# How a workflow logs in, with no stored AWS key:
#   1. GitHub gives the running job a short-lived signed token (a JWT) whose claims say which
#      repo, branch and environment it is (e.g. sub = "repo:owner/name:environment:production").
#   2. The job calls sts:AssumeRoleWithWebIdentity with that token.
#   3. AWS checks the signature against GitHub's published keys (this provider says to trust
#      token.actions.githubusercontent.com), then the role's trust policy checks the claims.
#   4. AWS returns credentials that expire within an hour.
#
# Creating the provider grants nothing by itself: until a role's trust policy names it, no
# workflow can assume anything. Cost: free.
resource "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"

  # The token's audience ("aud" claim). aws-actions/configure-aws-credentials requests a token
  # for sts.amazonaws.com; tokens meant for anything else are refused.
  client_id_list = ["sts.amazonaws.com"]

  # No thumbprint_list: AWS verifies GitHub's certificate against its own trusted CAs for this
  # provider, so pinned thumbprints are no longer needed (and would break when GitHub rotates).
}

output "github_oidc_provider_arn" {
  description = "Referenced by role trust policies (infra/pipeline)."
  value       = aws_iam_openid_connect_provider.github.arn
}
