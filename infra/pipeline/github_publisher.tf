# The role GitHub Actions assumes to publish the graph (.github/workflows/publish-graph.yml).
# Two policies, two questions:
#   trust policy       WHO may assume this role?   only this repo's `production` environment
#   permission policy  WHAT may they then do?      read silver runs and layout state, write state
# The graph itself goes to Cloudflare R2 with a separate, scoped R2 token (a GitHub secret).

locals {
  # GitHub's OIDC `sub` names the owner and repo together with their immutable numeric ids:
  #   repo:<owner>@<owner id>/<repo>@<repo id>:environment:<environment>
  # (read from CloudTrail, 2026-12-04). The ids never change, so a repo deleted and re-created
  # under the same name, by anyone, can't match. A rename changes only the name parts.
  github_owner       = "byrnesy924"
  github_owner_id    = "89000131"
  github_repo        = "deepsets.io" # renamed from Boiler-Room-Analytics 2026-12-04
  github_repo_id     = "888311615"
  github_environment = "production"
  github_sub = join("", [
    "repo:${local.github_owner}@${local.github_owner_id}/",
    "${local.github_repo}@${local.github_repo_id}:environment:${local.github_environment}",
  ])
}

# Created by infra/account (one per AWS account); looked up here by its URL.
data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

data "aws_iam_policy_document" "publisher_trust" {
  statement {
    sid     = "GitHubProductionEnvironmentOnly"
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github.arn]
    }
    # The token must be meant for AWS...
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # ...and come from a job in this repo running in the `production` environment. GitHub only
    # lets `main` use that environment (its deployment branch rule), so branches, forks and pull
    # requests can't match. StringEquals, not StringLike: no wildcards, nothing else matches.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = [local.github_sub]
    }
  }
}

resource "aws_iam_role" "publisher" {
  name                 = "boiler-room-publisher"
  description          = "GitHub Actions (production environment): publish the web graph"
  assume_role_policy   = data.aws_iam_policy_document.publisher_trust.json
  max_session_duration = 3600 # credentials last at most an hour
}

data "aws_iam_policy_document" "publisher" {
  # Key names only, not contents. Needed for two reasons: the workflow downloads a silver run
  # with `aws s3 sync` (which lists), and without it S3 answers a missing key with 403 instead
  # of 404, which publish_graph would treat as an error rather than "no layout state yet".
  statement {
    sid       = "ListPrivateBucket"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.private.arn]
  }

  # Inputs: the cleaned (silver) data the export reads, and the live layout state to warm-start.
  statement {
    sid     = "ReadSilverAndState"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.private.arn}/silver/*",
      "${aws_s3_bucket.private.arn}/web-state/*",
    ]
  }

  # Outputs: the new version's layout state and manifest. No delete anywhere: versions and
  # lineage are kept, and a compromised workflow can't wipe them.
  statement {
    sid       = "WriteState"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.private.arn}/web-state/*"]
  }
}

resource "aws_iam_role_policy" "publisher" {
  name   = "publish-graph"
  role   = aws_iam_role.publisher.id
  policy = data.aws_iam_policy_document.publisher.json
}

output "publisher_role_arn" { # GitHub variable AWS_PUBLISHER_ROLE_ARN (not a secret)
  value = aws_iam_role.publisher.arn
}
