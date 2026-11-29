# Custom domain: only created when var.domain_name is set (count = 0 otherwise). Expects a
# Route 53 hosted zone for the domain (made automatically when you buy it through Route 53).

data "aws_route53_zone" "site" {
  count = var.domain_name == null ? 0 : 1
  name  = var.domain_name
}

resource "aws_acm_certificate" "site" {
  count             = var.domain_name == null ? 0 : 1
  provider          = aws.us_east_1
  domain_name       = var.domain_name
  validation_method = "DNS"
  lifecycle {
    create_before_destroy = true
  }
}

# ACM proves we own the domain by asking for a DNS record; we create it in the zone.
resource "aws_route53_record" "validation" {
  for_each = var.domain_name == null ? {} : {
    for o in aws_acm_certificate.site[0].domain_validation_options : o.domain_name => o
  }
  zone_id = data.aws_route53_zone.site[0].zone_id
  name    = each.value.resource_record_name
  type    = each.value.resource_record_type
  records = [each.value.resource_record_value]
  ttl     = 300
}

resource "aws_acm_certificate_validation" "site" {
  count                   = var.domain_name == null ? 0 : 1
  provider                = aws.us_east_1
  certificate_arn         = aws_acm_certificate.site[0].arn
  validation_record_fqdns = [for r in aws_route53_record.validation : r.fqdn]
}

resource "aws_route53_record" "site" {
  for_each = var.domain_name == null ? toset([]) : toset(["A", "AAAA"])
  zone_id  = data.aws_route53_zone.site[0].zone_id
  name     = var.domain_name
  type     = each.key
  alias {
    name                   = aws_cloudfront_distribution.site.domain_name
    zone_id                = aws_cloudfront_distribution.site.hosted_zone_id
    evaluate_target_health = false
  }
}
