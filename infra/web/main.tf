# Static hosting: a private S3 bucket that only CloudFront can read (origin access control), and
# a CloudFront distribution in front of it with HTTPS, compression and security headers.
#
#   /index.html, /           Cache-Control: no-cache            (set by the deploy script)
#   /assets/*                hashed names, cached for a year     (set by the deploy script)
#   /data/graph.v1.json      graph file, 5 minutes               (npm run publish:data)
#   /graph/v1/...            reserved for the back end's versioned graph files (backend design)

data "aws_caller_identity" "current" {}

locals {
  headers = jsondecode(file("${path.module}/../../web/security/headers.json"))
  csp_directives = merge(local.headers.contentSecurityPolicy, {
    "connect-src" = compact(concat(local.headers.contentSecurityPolicy["connect-src"], [var.chat_api_origin]))
  })
  csp = join("; ", [for name, values in local.csp_directives : "${name} ${join(" ", values)}"])
}

# --- Bucket --------------------------------------------------------------------------------

resource "aws_s3_bucket" "site" {
  bucket        = "boiler-room-web-${data.aws_caller_identity.current.account_id}"
  force_destroy = true # everything in it is rebuilt by a deploy, so teardown may empty it
}

resource "aws_s3_bucket_ownership_controls" "site" {
  bucket = aws_s3_bucket.site.id
  rule {
    object_ownership = "BucketOwnerEnforced" # no ACLs: access is only via the bucket policy
  }
}

resource "aws_s3_bucket_public_access_block" "site" {
  bucket                  = aws_s3_bucket.site.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "site" {
  bucket = aws_s3_bucket.site.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Only this distribution may read objects (and nothing may list or write through it).
data "aws_iam_policy_document" "site" {
  statement {
    sid       = "CloudFrontRead"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.site.arn}/*"]
    principals {
      type        = "Service"
      identifiers = ["cloudfront.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "AWS:SourceArn"
      values   = [aws_cloudfront_distribution.site.arn]
    }
  }
}

resource "aws_s3_bucket_policy" "site" {
  bucket = aws_s3_bucket.site.id
  policy = data.aws_iam_policy_document.site.json
  # The public access block must exist first, or AWS may reject the policy call.
  depends_on = [aws_s3_bucket_public_access_block.site]
}

# --- CloudFront ----------------------------------------------------------------------------

resource "aws_cloudfront_origin_access_control" "site" {
  name                              = "boiler-room-web"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

# AWS-managed policy: caches by path only, honours the Cache-Control the deploy sets, and
# compresses (gzip + brotli) at the edge.
data "aws_cloudfront_cache_policy" "optimized" {
  name = "Managed-CachingOptimized"
}

resource "aws_cloudfront_response_headers_policy" "security" {
  name    = "boiler-room-web-security"
  comment = "CSP and security headers; source: web/security/headers.json"

  security_headers_config {
    content_security_policy {
      content_security_policy = local.csp
      override                = true
    }
    content_type_options {
      override = true # X-Content-Type-Options: nosniff
    }
    frame_options {
      frame_option = "DENY"
      override     = true
    }
    referrer_policy {
      referrer_policy = local.headers.referrerPolicy
      override        = true
    }
    strict_transport_security {
      access_control_max_age_sec = 63072000 # 2 years: browsers only ever use HTTPS for this site
      include_subdomains         = true
      preload                    = false # preload lists are hard to leave; decide once on a real domain
      override                   = true
    }
  }

  custom_headers_config {
    items {
      header   = "Permissions-Policy"
      value    = local.headers.permissionsPolicy
      override = true
    }
  }
}

resource "aws_cloudfront_distribution" "site" {
  enabled             = true
  comment             = "Boiler Room graph (web/)"
  default_root_object = "index.html"
  is_ipv6_enabled     = true
  http_version        = "http2and3"
  price_class         = "PriceClass_100" # edges in Europe and North America: cheapest, covers the UK
  aliases             = var.domain_name == null ? [] : [var.domain_name]

  origin {
    origin_id                = "site"
    domain_name              = aws_s3_bucket.site.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.site.id
  }

  default_cache_behavior {
    target_origin_id           = "site"
    viewer_protocol_policy     = "redirect-to-https"
    allowed_methods            = ["GET", "HEAD"]
    cached_methods             = ["GET", "HEAD"]
    compress                   = true
    cache_policy_id            = data.aws_cloudfront_cache_policy.optimized.id
    response_headers_policy_id = aws_cloudfront_response_headers_policy.security.id
  }

  # The app has no client-side routes (state is in ?node=), so no SPA fallback: a missing file
  # is a real error. S3 answers 403 for missing keys (CloudFront can't list); cache that briefly.
  custom_error_response {
    error_code            = 403
    error_caching_min_ttl = 10
  }

  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }

  viewer_certificate {
    cloudfront_default_certificate = var.domain_name == null
    acm_certificate_arn            = var.domain_name == null ? null : aws_acm_certificate_validation.site[0].certificate_arn
    ssl_support_method             = var.domain_name == null ? null : "sni-only"
    minimum_protocol_version       = var.domain_name == null ? "TLSv1" : "TLSv1.2_2021"
  }
}
