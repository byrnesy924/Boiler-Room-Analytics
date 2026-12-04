# Set these at Porkbun as deepsets.io's nameservers (replacing Porkbun's own).
output "name_servers" {
  value = cloudflare_zone.deepsets.name_servers
}

output "zone_status" { # "pending" until Porkbun's change propagates, then "active"
  value = cloudflare_zone.deepsets.status
}

output "graph_bucket" { # src/publish_graph.py: BRA_PUBLIC_BUCKET; wrangler.jsonc R2 binding
  value = cloudflare_r2_bucket.graph.name
}

output "r2_endpoint" { # src/publish_graph.py: BRA_R2_ENDPOINT
  value = "https://${var.cloudflare_account_id}.r2.cloudflarestorage.com"
}
