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

## Phase 2: Storage and static hosting (~$0–1/month)
**Goal:** the site and graph live on the internet behind CloudFront; the layout state is backed up.

**Concepts:** S3 buckets, keys, bucket policies · Block Public Access · versioning and
noncurrent versions · lifecycle rules · encryption at rest (SSE-S3) · CloudFront distribution,
origins, behaviours, cache policies · origin access control (OAC) · `Cache-Control` and
invalidations · ACM certificates and Route 53 (optional).

| # | Step | Who |
|---|---|---|
| 2.1 | Private bucket module: Block Public Access, versioning, SSE-S3, lifecycle (delete noncurrent versions after 90 days), `prevent_destroy` lifecycle guard. | [Agent] drafts, [Together] read plan, [You] apply |
| 2.2 | **Back up `layout_state.json` immediately** to `web-state/<current>/`. Upload it twice and list object versions to see versioning work. | [You] |
| 2.3 | Site bucket and public (graph) bucket: both private, readable only by CloudFront. | [Agent] drafts, [You] apply |
| 2.4 | CloudFront: one distribution; origins site bucket (`/*`) and public bucket (`/graph/*`); OAC; compression on; managed caching policy; security response headers; `index.html` short cache, hashed assets long cache. | [Agent] drafts, [Together] walk through every behaviour in the plan, [You] apply |
| 2.5 | First deploy: `npm run build -- --mode published` (loads `/graph/v1/latest.json`), `aws s3 sync dist/ s3://<site-bucket> --delete`; publish the graph with `src/publish_graph.py` to the real bucket. | [You] |
| 2.6 | Verify: `curl -I` the graph file and `latest.json` (check `cache-control`, `content-encoding`, `x-cache: Hit from cloudfront` on the second request); the direct S3 URL returns 403. | [Together] |
| 2.7 | Optional custom domain: ACM certificate in `us-east-1` (free), Route 53 hosted zone ($0.50/month). | [You] decide, [Agent] drafts |
| 2.8 | Check CloudFront's flat-rate Free plan terms; adopt it if it fits (may include basic WAF rate limiting). | [Together] |

**Check:** the site loads from the CloudFront URL and draws the map; Cost Explorer shows ~$0 after a few days.
**Done when:** you can explain OAC, why the graph file is cached forever while `latest.json` isn't, and why the site has its own bucket.

---

## Phase 3: Publishing automation (~$0)
**Goal:** publishing and site deploys run from GitHub Actions with no stored AWS keys; rollback rehearsed.

**Concepts:** OIDC federation · IAM role trust policies vs permission policies · least
privilege (exact actions on exact ARNs) · CloudTrail · CI workflows.

| # | Step | Who |
|---|---|---|
| 3.1 | Terraform: GitHub OIDC identity provider; `publisher` role trusted only by this repo's `main` branch; policy with exact actions (e.g. `s3:GetObject` on `silver/*`, `s3:PutObject` on `graph/v1/*` and `web-state/*`, `s3:DeleteObject` on `graph/v1/*`, `cloudfront:CreateInvalidation` on the one distribution). | [Agent] drafts, [Together] read each statement, [You] apply |
| 3.2 | Upload a silver run from your laptop (the clean job's output) so CI has an input. | [You] |
| 3.3 | Workflow `publish-graph.yml` (manual trigger, inputs `fresh_communities`, `relayout`): read the silver run → export → publish. Role ARN stored as a GitHub variable (not a secret key). | [Agent] drafts, [You] run it |
| 3.4 | Workflow `deploy-site.yml` on push to `main`: build, `s3 sync` to the site bucket, invalidate `/index.html`. Separate, narrower role. | [Agent] drafts, [You] run it |
| 3.5 | Find the workflow's `AssumeRoleWithWebIdentity` event in CloudTrail. | [Together] |
| 3.6 | Rehearse a rollback to the previous version and back; confirm the site follows within ~60 s. | [You] |
| 3.7 | Calendar reminder: quarterly `--fresh-communities` run (TODO 1). | [You] |

**Check:** a workflow run publishes a new `graphVersion`; a re-run with no data change publishes nothing.
**Done when:** you can explain what the trust policy allows and why no access key exists.

---

## Phase 4: Chat backend (~$0–2/month + LLM tokens, capped)
**Goal:** contract part 6 is live, streamed, grounded, and unable to overspend.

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
- Raw csv -> clean and quality checks -> silver layer with runID. Old data is not overwritten, it is immutable.
- export graph with Version and manifest
- publish the graph to an endpoint (graph/v1/<graph_version>.json + latest.json)
- Browser follows the latest.json (its a pointer) and will get the most recent graph
Single command for these steps: `src/refresh_web_graph.py` 

- Manifest records lineage