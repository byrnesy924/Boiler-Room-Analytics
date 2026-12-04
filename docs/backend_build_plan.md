# Back-end build plan (built together)
Step-by-step plan for the cloud back end in [backend_deisgn.md](backend_deisgn.md). It is written
so the project owner learns data engineering and AWS by building it alongside the agent, not by
handing it off. Live document: tick steps off and add notes as we go.

## How we work together

### Roles
| Tag | Who | Does |
|---|---|---|
| **[You]** | Project owner | Owns the AWS account. Runs every command that creates, changes or deletes cloud resources (`terraform apply`, `destroy`, `aws s3 sync`, console clicks). Makes the decisions. |
| **[Agent]** | Claude | Drafts code, Terraform and tests; explains each concept the first time it appears; prepares the exact commands for you to run. Never applies, deploys or deletes. |
| **[Together]** | Both | Read `terraform plan` output line by line, decide, verify results, debug. |

### The loop for every step
1. **Why:** one or two sentences on the concept and why this choice.
2. **Plan:** inputs → action → outputs → how we'll verify.
3. **Do:** small, reviewable changes. The agent writes; you read before running.
4. **Check:** run the verification and look at the actual output together.
5. **Takeaway:** one line to remember, plus the alternative not chosen and its trade-off.

### Ground rules
- The agent explains each `terraform plan` before you apply it: what gets created, why, what
  it costs. Nothing is applied without the plan being read.
- No credentials in the repo, in chat, or in Terraform state. Short-lived SSO or OIDC sessions only.
- One small PR per phase (or per few steps), so every change is reviewable.
- **Teach-back:** at the end of each phase, you explain the phase in your own words
  (3–5 lines in the "Learning log" at the bottom). Gaps become the next session's first topic.
- If you want to go faster on a step, say "just do it": we skip Why and Takeaway, never Plan and Check.

### Session shape (about 1–2 hours)
1. Recap the last teach-back (5 min).
2. One to three steps from the current phase, using the loop above.
3. Tick the steps off here, write the learning log entry, commit.

---

## Phase 0: Account and guardrails ($0)
**Goal:** a secure AWS account that can't surprise you with a bill, and a working IaC setup.

**Progress:** 0.1–0.6 done 2026-11-29 (state bucket applied; bootstrap state migrated to S3). Account predates 2025 (legacy free tier: the
always-free offers apply; 12-month offers have expired).

**Concepts:** root user · IAM (users, roles, policies) · IAM Identity Center (SSO) · regions ·
AWS Budgets · tags · infrastructure as code (IaC) · Terraform state and locking.

| # | Step | Who |
|---|---|---|
| 0.1 | Create or secure the AWS account: MFA on root, delete any root access keys, set alternate contacts. From now on root is only for billing emergencies. | [You], agent explains why root is dangerous |
| 0.2 | Choose a home region near you. Note: the ACM certificate for a CloudFront custom domain must be in `us-east-1` regardless. | [Together] |
| 0.3 | Enable IAM Identity Center; create your admin user with MFA; `aws configure sso`; verify with `aws sts get-caller-identity`. | [You], agent walks through SSO vs IAM users |
| 0.4 | AWS Budgets: email alerts at $5 actual and $10 forecast. Turn on free-tier usage alerts and Cost Explorer. | [You] |
| 0.5 | Decide the IaC tool: Terraform (recommended: plain HCL (Terraform's config language), readable plans, transferable skill) or CDK. Record the decision below. | [Together] |
| 0.6 | Apply `infra/bootstrap/` (state bucket: versioned, public access blocked, encrypted, `prevent_destroy`; drafted 2026-11-26). Then migrate the bootstrap's own local state into the bucket (`init -migrate-state`). Later stacks (`infra/web/`, then chat and data) use the S3 backend with `use_lockfile = true` and `default_tags`. | [Together] review, [You] apply |
| 0.7 | Practice run: create a throwaway resource (e.g. an empty SSM parameter), read the plan, apply, change it, `destroy` it. Then bring the two console-made budgets (0.4) under Terraform with `import` blocks, replacing the duplicate in `infra/web/budget.tf`. | [Together] |

**Check:** `get-caller-identity` shows your SSO role, not root; the budget appears in Billing;
`terraform state list` works against the S3 backend.
**Done when:** you can explain what Terraform state is, why it's in S3, and how to tear down.

---

## Phase 1: Local pipeline changes (no AWS, $0)
**Goal:** all code for versioned, idempotent publishing, tested locally before any cloud resource.

**Progress:** 1.1 done 2026-11-29 (re-export on identical data gave the same `sha8`). 1.2 done 2026-11-29 (golden file; drift exercise done). 1.3 done 2026-11-29 (`src/silver.py`; silver added alongside the legacy parquet, unchanged data reuses the latest run, export falls back to the legacy file; re-clean is deterministic; input paths recorded relative to the repo). 1.3b done 2026-11-29 (`src/silver_quality.py`, 13 checks; real data: one warning, the Loods duplicate, TODO 10). 1.4 part A done 2026-11-30: `src/storage.py` (Local/S3 adapters + CDN, shared tests with moto), `src/graph_contract.py` (contract constants, version id, reader with invariant checks; shared by publish and chat), exporter writes `graph.v1.manifest.json`. Part B code done 2026-11-30: `src/publish_graph.py` (publish, rollback, pull-state, status; 12 tests incl. moto end to end). 1.4 done 2026-11-30: owner's failing-upload test passes; local publish of `20261130T185627Z-d423a3b3` (same content hash as 1.1); one command `src/refresh_web_graph.py`, runbook at the top of `docs/pipeline_map.md`. 1.5 covered by 1.4's moto tests. 1.6 done 2026-11-30: `StaticFileSource` detects and follows the pointer (relative `url`, graphVersion must match; no browser hash check); `data:sync` copies the local fake bucket; `npm run dev -- --mode published`. Phase 2 must build with `--mode published`.

**Concepts:** immutable artifacts · content hashing · idempotency (re-running changes nothing) ·
manifests and lineage · contract tests · `moto` (fake AWS for tests) · storage abstraction.

| # | Step | Who |
|---|---|---|
| 1.1 | Add `graphVersion` (`<compact UTC time>-<sha8>`, e.g. `20261123T100000Z-3fa91c2e`) to the exporter. Front end: optional when reading (tolerant reader), falls back to `generatedAt`. Contract change: `src/export_web_graph.py`, `web/src/datasource/contract.ts`, both docs together. | [Agent] writes, [You] review the hashing logic |
| 1.2 | Shared sample payload `docs/contract/graph.v1.sample.json`, validated by the Python and TypeScript test suites. | [Agent], [Together] break it on purpose to see both suites fail |
| 1.3 | Clean job writes `silver/cleaned_boiler_room_data/run=<runId>/data.parquet` + `_manifest.json` (locally under `data/processed/`). Touches legacy `src/main.py`: agree the exact change first. | [Together] design, [Agent] writes |
| 1.3b | Silver data-quality checks at clean time: row count vs. the previous run, nulls in key columns, duplicate sets; results in the silver manifest; a critical failure writes no run. | [Together] choose thresholds, [Agent] writes |
| 1.4 | `src/publish_graph.py`: one storage interface with two backends (local folder, S3). Steps: validate → upload graph → read back and check SHA-256 → upload layout state and manifest → write `latest.json`. Also: skip if hash unchanged, `rollback <graphVersion>`, retention (keep 10, never the current or previous). | [Together] design the interface, [Agent] writes, [You] write one of the tests |
| 1.5 | Tests with `moto`: happy path, unchanged data, failed upload leaves `latest.json` untouched, rollback, retention. | [Agent], [You] run them |
| 1.6 | Front end: `StaticFileSource` follows `latest.json` when `VITE_GRAPH_URL` points at a pointer. | [Agent] |
| 1.7 | End-to-end dry run: clean → export → publish to a local "fake bucket" folder; inspect the files; run again and see nothing republished. | [You] run, [Together] inspect |

**Check:** `uv run pytest tests/test_publish_graph.py`, front-end `npm test` pass; second run says "unchanged".
**Done when:** you can explain why `latest.json` is written last and why the hash excludes `generatedAt`.

---

## Phase 2: Storage and static hosting (~$0/month)
**Goal:** the site and graph live on the internet at `https://map.deepsets.io`; the layout state is backed up.

**Change of plan (2026-12-02):** AWS refused to verify the account for CloudFront (usage too
low). Serving moves to **Cloudflare** (free plan); everything else stays on AWS. Decided:
Workers static assets for the site, **R2** for the graph (S3-compatible: `publish_graph` reuses
`S3Storage`), one Worker so `/graph/*` is same origin (A1: no CORS, CSP unchanged), Cloudflare
DNS for `deepsets.io` (replaces Route 53). The AWS CloudFront draft is torn down (2.3); git keeps it.

**Concepts:** S3 buckets, keys, bucket policies · Block Public Access · versioning and
noncurrent versions · lifecycle rules · encryption at rest (SSE-S3) · DNS zones, nameservers and
delegation · edge caching and `Cache-Control` · Workers (code at the edge), bindings, static
assets · R2 and S3 API compatibility · scoped API tokens · free-tier limits and budget alerts.

**Free-tier safety:** Workers Free cannot bill: over 100,000 Worker requests/day returns error
1027 until midnight UTC (static asset requests are free and unlimited and don't run the Worker).
R2 is the only billable part (free: 10 GB-month, 10M reads, 1M writes; no egress fees); a
Cloudflare **budget alert** emails on any usage-based spend. The Worker caches graph files at the
edge so most visits never read R2.

| # | Step | Who |
|---|---|---|
| 2.1 | ✅ Private bucket in a new `infra/pipeline` stack (own state; later holds scraper/pipeline resources): HTTPS-only bucket policy, Block Public Access, versioning, SSE-S3, lifecycle (delete noncurrent versions after 90 days), `prevent_destroy` lifecycle guard. | [Agent] drafts, [Together] read plan, [You] apply |
| 2.2 | ✅ **Back up `layout_state.json` immediately** to `web-state/<current>/`. Upload it twice and list object versions to see versioning work. | [You] |
| 2.3 | ✅ Tear down the partial AWS `infra/web` apply (two empty buckets, OAC, headers policy): `terraform destroy`, then remove the stack. | [You] destroy, [Agent] removes files |
| 2.4 | ✅ Cloudflare account: MFA, payment method (needed to enable R2), **budget alert** (Billing → Billable Usage, $1), Terraform API token scoped to: Zone Edit + DNS Edit (account's zones), Workers R2 Storage Edit. | [You], [Agent] guides |
| 2.5 | ✅ `infra/edge` (Cloudflare provider, state in the same S3 bucket): zone `deepsets.io`, R2 bucket `boiler-room-graph`. (Done 2026-12-02: the token couldn't create zones or edit zone settings, so the zone was made in the dashboard and imported; Always Use HTTPS and min TLS 1.2 set by hand, recorded in `main.tf`.) Then switch nameservers at Porkbun (DNSSEC off first) and wait for the zone to go **active**. | [Agent] drafts, [Together] read plan, [You] apply and switch |
| 2.6 | ✅ Worker (`web/worker/`) + `web/wrangler.jsonc`: static assets from `dist/` (`.assetsignore` drops the local `data/` and `graph/` copies), `run_worker_first` for `/graph/*` only, R2 binding, edge cache for graph files, security headers via `_headers` generated from `web/security/headers.json`, custom domain `map.deepsets.io`. Test locally with `wrangler dev`. | [Agent] writes, [Together] review, [You] run |
| 2.7 | ✅ (first R2 publish `20261130T190432Z-d423a3b3`, 2026-12-02) `publish_graph --target s3` writes the graph to R2 (boto3 client with the R2 endpoint; no CDN invalidation needed) and state/manifest to the AWS private bucket. R2 API token scoped to the one bucket, Object Read & Write. | [Agent] writes + tests, [You] create the token |
| 2.8 | ✅ (2026-12-02, live at https://map.deepsets.io, `noindex` while pre-launch) First deploy: `npm run build -- --mode published`, `npm run deploy` (`wrangler deploy`); `uv run python -m src.refresh_web_graph --target s3`. | [You] |
| 2.9 | ✅ (2026-12-04) Verify: `curl.exe -sI` `latest.json` and the graph file (`cache-control`, `content-encoding`, `X-Graph-Cache: HIT` on the second request (set by the Worker), security headers); the R2 bucket has no public URL; the site draws the map. | [Together] |

**Pre-launch (2026-12-02):** every response carries `X-Robots-Tag: noindex, nofollow` and
`robots.txt` blocks `/graph/`. **At launch:** remove `robotsTag` in `web/security/securityHeaders.ts`
(keep the `/graph/` rule) and check 1001tracklists' terms on republishing derived data.

**Check:** `https://map.deepsets.io` draws the map; Cloudflare's billable usage shows $0; AWS Cost Explorer ~$0.
**Done when:** you can explain nameserver delegation, why the graph file is cached forever while `latest.json` isn't, why `/graph/*` runs the Worker but `/assets/*` doesn't, and what happens if the free tier is exceeded.

---

## Phase 3: Publishing automation (~$0)
**Goal:** publishing the graph and deploying the site run from GitHub Actions, not your laptop:
no stored AWS keys, Cloudflare tokens scoped to one job each, rollback rehearsed.

**Rewritten for Cloudflare (2026-12-04).** Two clouds, two ways for CI to prove who it is:
- **AWS (private bucket): OIDC, no stored key.** GitHub signs a short-lived token saying "this is
  repo X, environment `production`"; AWS trusts that signature and hands back credentials that
  expire within an hour. Nothing long-lived exists to leak.
- **Cloudflare (R2 graph, Worker): stored tokens.** Cloudflare doesn't accept GitHub's OIDC
  tokens, so CI holds API tokens as GitHub **secrets**. Damage from a leak is limited by: one
  token per job with the narrowest permissions, the `production` environment (only `main` can read
  its secrets; pull requests from forks never can), separate tokens from your laptop's (revoke one
  without the other), and a rotation date.

**Concepts:** OIDC federation · IAM trust policies vs permission policies · least privilege
(exact actions on exact ARNs and prefixes) · GitHub environments, secrets vs variables ·
token scoping and rotation · CloudTrail and Cloudflare audit logs · CI workflows.

**What CI gets (and nothing more):**

| Job | AWS (OIDC role) | Cloudflare (secret) |
|---|---|---|
| Publish graph | `publisher` role: list the private bucket under `silver/` and `web-state/`; get `silver/*` and `web-state/*`; put `web-state/*` | R2 token `ci-publish-graph`: Object Read & Write on `boiler-room-graph` only |
| Deploy site | none | API token `ci-deploy-site`: Workers Scripts Edit (+ whatever the custom domain needs; found with a dry run) |

| # | Step | Who |
|---|---|---|
| 3.1 | ✅ (2026-12-04) Terraform: GitHub OIDC identity provider in `infra/account` (one per AWS account). | [Agent] drafts, [Together] read the plan, [You] apply |
| 3.2 | ✅ (2026-12-04) Terraform: `publisher` role in `infra/pipeline`. Trust policy: only `repo:byrnesy924@89000131/deepsets.io@888311615:environment:production` (GitHub's `sub` includes the immutable owner and repo ids, found in CloudTrail 2026-12-04; repo renamed from Boiler-Room-Analytics), audience `sts.amazonaws.com`. Permission policy: the exact actions in the table above, on the private bucket's ARN and prefixes. | [Agent] drafts, [Together] read every statement, [You] apply |
| 3.3 | Cloudflare: create the two CI tokens (separate from the laptop ones). Note their expiry dates. | [You], [Agent] guides |
| 3.4 | GitHub: environment `production` (deployment branches: `main` only). **Secrets:** `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `CLOUDFLARE_API_TOKEN`. **Variables** (not secret): `AWS_PUBLISHER_ROLE_ARN`, `BRA_PRIVATE_BUCKET`, `BRA_PUBLIC_BUCKET`, `BRA_R2_ENDPOINT`, `CLOUDFLARE_ACCOUNT_ID`. | [You] |
| 3.5 | Upload the latest silver run to `silver/cleaned_boiler_room_data/run=<id>/` in the private bucket so CI has an input. | [You] |
| 3.6 | ✅ (2026-12-04; first run needed the `sub` fix in 3.2) Workflow `publish-graph.yml` (manual trigger; inputs `fresh_communities`, `relayout`): OIDC login → download the latest silver run → write the R2 keys to a temporary `[r2]` profile → `refresh_web_graph --skip-clean --target s3` (pulls the live layout state first). | [Agent] drafts, [Together] review, [You] run it |
| 3.7 | ✅ (2026-12-04) Rewrite the deploy job in `.github/workflows/web.yml`: after the quality gates pass on `main`, `npm run deploy` with `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`. Quality gates stay on every PR (no secrets needed). | [Agent] drafts, [You] push and watch it |
| 3.8 | AWS half done 2026-12-04 (CloudTrail showed the refused `sub`); Cloudflare audit log still to look at. Find the evidence: the workflow's `AssumeRoleWithWebIdentity` event in CloudTrail (who, which repo, when), and the token use in Cloudflare's audit log. | [Together] |
| 3.9 | Rehearse a rollback: `publish_graph --target s3 rollback <previous>`, watch the site follow within ~2 minutes, then roll forward. Check the old-chunk question from Phase 2 after the second CI deploy. | [You] |
| 3.10 | Calendar reminders: quarterly `--fresh-communities` run (TODO 1); rotate the Cloudflare tokens before they expire. | [You] |

**Check:** a workflow run publishes a new `graphVersion` (or `unchanged` with no data change); a
push to `main` deploys the site; a PR runs the checks without access to any secret.
**Done when:** you can explain what the trust policy allows, why the AWS side has no stored key
but the Cloudflare side does, and what limits the damage if a Cloudflare token leaks.

---

## Phase 4: Chat backend (~$0–2/month + LLM tokens, capped)
**Goal:** contract part 6 is live, streamed, grounded, and unable to overspend.

**To rewrite before starting (hosting moved to Cloudflare, 2026-12-02):** steps 4.5 and 4.7
assume CloudFront in front of the Lambda (the `/api/*` behaviour, the secret origin header) and
the graph in S3. Options to decide then: the Worker proxies `/api/*` to the Lambda Function URL
(same origin, the secret header added by the Worker, streaming passed through), or the browser
calls the Function URL directly (CORS, `connect-src`). The Lambda reads the graph from R2 (a
read-only R2 token in SSM) or from a copy in the private bucket.

**Concepts:** Lambda (runtime, handler, cold/warm start, memory, timeout, concurrency) ·
Function URLs and response streaming · SSE · DynamoDB (partition keys, on-demand, TTL,
conditional and atomic updates) · SSM SecureString and KMS · CloudFront origin headers.

| # | Step | Who |
|---|---|---|
| 4.1 | Language: **Python** (decided). Agree the streaming setup from your previous implementation. The front end's event validator is TypeScript, so contract-test the Python stream by running the recorded mock streams and the deployed output through it (or port it to a Python test). | [Together] |
| 4.2 | Chat core, built and tested locally first: request validation (6.6 #6, #8), graph loaded into memory from `latest.json`, tools (`search_nodes`, `get_neighbours`, `shortest_path`, `community_summary`), LLM loop, stream writer that holds back unfinished links and drops unknown ids (6.6 #3). Tested against the front end's recorded mock streams. | [Agent] writes, [You] write the tool for one of the four, [Together] review prompts |
| 4.3 | DynamoDB table design: one table, keys `rate#<clientHash>#<minute>`, `spend#<yyyy-mm-dd>`, `feedback#<messageId>`; TTL on rate rows. Walk through an atomic `ADD` with a condition, and why the client IP is hashed. | [Together] design, [Agent] drafts Terraform, [You] apply |
| 4.4 | Put the LLM key in SSM yourself: `aws ssm put-parameter --type SecureString`. Terraform only references the name, so the value never lands in state. | [You] |
| 4.5 | Lambda + Function URL (`RESPONSE_STREAM`, auth `NONE`, the function rejects requests without CloudFront's secret header) + role (`ssm:GetParameter` on the one parameter, `dynamodb:UpdateItem`/`PutItem` on the table, `s3:GetObject` on `graph/v1/*`) + log group (14 days) + timeout and memory set explicitly. | [Agent] drafts, [Together] read plan, [You] apply |
| 4.6 | Concurrency ceiling: set reserved concurrency (e.g. 5). New accounts may have a quota of 10, and AWS keeps 10 unreserved, so request a (free) quota increase first if refused. | [You] |
| 4.7 | CloudFront `/api/*` behaviour: caching disabled, POST allowed, origin request policy forwards the body headers and `CloudFront-Viewer-Address`, origin custom secret header. The 15 s `: ping` keeps the stream inside CloudFront's origin read timeout. | [Agent] drafts, [You] apply |
| 4.8 | Verify with `curl -N`: `meta` within 2 s, pings, `done` at the end; abort mid-stream and confirm in the logs that the model call stopped (6.6 #7); hit the rate limit and see 429 with `Retry-After`. | [Together] |
| 4.9 | Set the provider's monthly spend limit and the daily cap value; trigger `over_budget` with a tiny test cap. | [You] |
| 4.10 | Feedback endpoint (6.5), idempotent per `messageId`. | [Agent], [You] verify the item in DynamoDB |

**Check:** the front end's chat works against the deployed endpoint; the back end's output passes the front end's event validator.
**Done when:** you can explain where every dollar of chat cost comes from and which three things cap it.

---

## Phase 5: Observability and cost review (~$0)
**Goal:** you hear about failures and spend before they matter.

**Concepts:** structured logs · CloudWatch Logs Insights · metrics and the Embedded Metric
Format · alarms · SNS topics · cost allocation tags.

| # | Step | Who |
|---|---|---|
| 5.1 | Structured JSON logs from the chat (request id, tokens, cost, tool timings, stop reason) and the publish script (graphVersion, stability line). | [Agent] |
| 5.2 | SNS email topic; alarms on Lambda errors, throttles, and daily spend > 80% of the cap. | [Agent] drafts, [You] apply and confirm the email subscription |
| 5.3 | Trigger each alarm on purpose once. | [Together] |
| 5.4 | Activate the `project` cost allocation tag in Billing (tags don't appear in Cost Explorer until activated). | [You] |
| 5.5 | Write a Logs Insights query for "cost and questions per day". | [Together] |
| 5.6 | Monthly 10-minute cost review: Cost Explorer by service and tag, compare with this plan's estimates. | [You], recurring |

**Done when:** every alarm has fired once and reached your inbox.

---

## Phase 6: Later, only when needed
| Item | Approach | Trigger to start |
|---|---|---|
| Time filter (README TODO 10) | Precompute per-period edge weights as static files on the CDN; live endpoint only for arbitrary ranges | Front end starts the time filter |
| Tiered loading (contract part 5) | Precompute `overview.json` and `communities/<key>.json` as static files | Graph nears ~5 MB gzip |
| Automated export | S3 event on a new silver run → export Lambda container (ECR) | Refreshes more than monthly |
| Automated scraping | EventBridge schedule → crawler (see `docs/web_scraper_design.md`) | Manual scraping becomes a chore |
| Database | Postgres (smallest option) for bronze/silver/gold | A concrete query files can't answer |

---

## Teardown
`terraform destroy` in `infra/prod/` removes everything except what is protected on purpose:
the private bucket (`prevent_destroy`, holds the irreplaceable layout state) and the state
bucket in `infra/bootstrap/`. To remove those too: download `web-state/`, lift the guard, empty
the buckets, destroy. SSM parameter values set by hand are deleted by hand.

## Decisions
| Decision | Options | Recommendation | Status |
|---|---|---|---|
| IaC tool (0.5) | Terraform, CDK | Terraform | **decided 2026-11-26: Terraform** |
| Home region (0.2) | `eu-west-2`, `us-east-1` | nearest region | **decided 2026-11-29: `eu-west-2` (London)**; a `us-east-1` provider alias for the CloudFront ACM certificate and billing alarms |
| Chat language (4.1) | TypeScript, Python + Web Adapter | TypeScript | **decided 2026-11-26: Python** (owner has shipped Lambda response streaming in Python before) |
| Custom domain (2.7) | yes, no | later | open |

## Learning log
One entry per phase, in your own words: what we built, why, and one thing that surprised you.

- Phase 0:
  - Security: root access is break glass only, configured an IAM user for the project.
  - Budgets: only alert, never spend. 
  - Terraform interacts with the AWS by allowing code to create, import, update, or destroy, etc. AWS resources
  - A .tf file holds the desired state for the AWS infrastructure. Using terraform plan shows the changes (creates, imports, edits, destroy, replace)
    - The state lives in S3, and is versioned, so its not tied to a machine.
  - running terraform apply applies the changes in the plan to the infrastructure
  - replace is the most risky operation - look for those in the plan and stop if any are undesirable.

Phase 1:
Define and implement the graph journey from raw data to published graph. The published graph is versioned, checked, and repeatable.
Before:
- Raw csv -> clean into parquet -> (export) convert to JSON -> copy onto the web
Now:
- Idempotency: running the publishing steps on the same graph produces the same graph, which can be validated
- Raw csv -> clean and quality checks -> silver layer with runID. Old data is not overwritten, it is immutable.
- export graph with Version and manifest; graph has a content hash and file hash
- publish the graph to an endpoint (graph/v1/<graph_version>.json + latest.json)
- Browser follows the latest.json (its a pointer) and will get the most recent graph
Single command for these steps: `src/refresh_web_graph.py` 

- Manifest records lineage

Phase 2:
- Couldn't use cloudfront with AWS, so went with Cloud flare
- Replaced original Porkbun DNS with Cloud flare edge node
- Set up R2 DB instead of S3 for Cloud flare
- Set up workers on cloudflare - get graph from back end to load for the user
  - Worker runs on /graph/\*, but not on /assets/\*
- Latest.json has a pointer that is cached in the browser for 60s (so on refresh it is always refreshed by the user)
  - Cloudflare caching of the graph is 1 year (edge node cache)

Phase 3:
- OpenID Connect (OIDC) = Authorisation method built on top of OAuth2
- Built CI/CD Pipeline with Github actions --> AWS trusts Github Action using OICD rather than having a key (currently using a key on my laptop)