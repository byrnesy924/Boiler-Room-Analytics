# The private bucket. Never served by CloudFront; only you (and later the CI roles) can read it.
#
#   web-state/<graphVersion>/layout_state.json   warm start for the next export (publish_graph)
#   web-state/<graphVersion>/manifest.json       lineage: inputs, git revision, quality, sha256
#   silver/, bronze/                             later phases
#
# Cost: S3 Standard, ~$0.024/GB-month in London. A few MB today: rounds to $0.

resource "aws_s3_bucket" "private" {
  bucket = "boiler-room-data-${data.aws_caller_identity.current.account_id}"
  lifecycle {
    prevent_destroy = true # the layout state can't be rebuilt identically; protect it
  }
}

# Every overwrite or delete keeps the old copy as a "noncurrent version": undo for mistakes.
resource "aws_s3_bucket_versioning" "private" {
  bucket = aws_s3_bucket.private.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "private" {
  bucket = aws_s3_bucket.private.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3: free, keys managed by AWS (KMS would cost per request)
    }
  }
}

resource "aws_s3_bucket_public_access_block" "private" {
  bucket                  = aws_s3_bucket.private.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ACLs off: access is decided only by IAM and the bucket policy, never per-object ACLs.
resource "aws_s3_bucket_ownership_controls" "private" {
  bucket = aws_s3_bucket.private.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "private" {
  bucket = aws_s3_bucket.private.id

  rule {
    id     = "expire-noncurrent-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 90 # undo window; after that old copies stop costing money
    }
  }

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 7 # failed big uploads leave invisible, billable parts behind
    }
  }
}

# Refuse any request not made over HTTPS (defence in depth; the AWS CLI and boto3 use HTTPS).
data "aws_iam_policy_document" "private" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    resources = [aws_s3_bucket.private.arn, "${aws_s3_bucket.private.arn}/*"]
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "private" {
  bucket = aws_s3_bucket.private.id
  policy = data.aws_iam_policy_document.private.json
  # Applied after Block Public Access, so S3 never evaluates the policy without it.
  depends_on = [aws_s3_bucket_public_access_block.private]
}
