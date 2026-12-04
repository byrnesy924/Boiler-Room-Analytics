# publish_graph reads this as BRA_PRIVATE_BUCKET.
output "private_bucket" {
  value = aws_s3_bucket.private.bucket
}
