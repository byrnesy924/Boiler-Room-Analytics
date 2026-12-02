# deepsets.io's DNS moves from Porkbun to Cloudflare (free). After the first apply, set the two
# `name_servers` outputs as the domain's nameservers at Porkbun; the zone turns "active" once
# the change has propagated.
resource "cloudflare_zone" "deepsets" {
  account = { id = var.cloudflare_account_id }
  name    = "deepsets.io"
  type    = "full" # Cloudflare is the authoritative DNS for the whole domain
  lifecycle {
    prevent_destroy = true # deleting the zone takes the whole domain offline
  }
}

# Set BY HAND in the dashboard (SSL/TLS → Edge Certificates), not here: the token editor didn't
# offer the Zone Settings permission (2026-12-02). Both are one-time switches.
#   Always Use HTTPS: On           (http:// → https://)
#   Minimum TLS Version: TLS 1.2   (old TLS refused)
# To manage them in Terraform later: give the token Zone Settings Edit, then add
#   resource "cloudflare_zone_setting" "always_https" { zone_id = ..., setting_id = "always_use_https", value = "on" }
#   resource "cloudflare_zone_setting" "min_tls"      { zone_id = ..., setting_id = "min_tls_version",  value = "1.2" }

# Published graphs: graph/v1/latest.json and graph/v1/<graphVersion>.json, written by
# src/publish_graph.py through R2's S3-compatible API. No public access: only the Worker reads
# it (binding), so the graph is served same origin at map.deepsets.io/graph/*.
# Free tier: 10 GB-month storage, 1M writes, 10M reads a month; no egress fees.
resource "cloudflare_r2_bucket" "graph" {
  account_id = var.cloudflare_account_id
  name       = "boiler-room-graph"
  location   = "weur" # Western Europe, near London
}
