# Web scraper design and implementation plan

Living document. It covers the scrapers that feed the pipeline: what they do today, the target
design on AWS Lambda and Step Functions, the contract between the scrapers and the clean job
(the bronze contract), and the implementation plan. Update the **Status** column and the
[Decision log](#decision-log) as stages land.

Related documents:
- `docs/backend_deisgn.md`: the downstream pipeline (silver `runId`, graph export, publishing).
  This document fills in its first box, `scrapers ──► raw (bronze)`.
- `docs/front_end_design.md`: the graph contract the whole pipeline ends in.

## Goals
- Scrape set tracklists from more than one radio station or platform (Boiler Room first, then
  others such as Rinse FM and NTS), and from more than one website.
- Run unattended on AWS: Lambda functions orchestrated by Step Functions, on a schedule.
- Add a new station by adding a config entry, not by writing a new script.
- Never lose what has already been scraped, and never scrape the same page twice without a reason.
- Be polite to the sites: low request rates, clear errors, and no scraping the sites forbid.

---

## Where we are today

| | `src/data_crawlers/scrape_live_1001tracklist_data.py` | `src/data_crawlers/scrape_live_tracklist_data.py` |
|---|---|---|
| Site | 1001tracklists.com | livetracklist.com |
| Finds sets from | The Boiler Room "source" index page; keeps links whose text contains `@` | 13 hardcoded sitemap XML pages; keeps URLs matching `boiler\|room` |
| Fetches | Local HTML cache first (`PATHS.scraper_cache`); otherwise spoofed browser headers, a hardcoded session cookie, `sleep(1)`, one retry on 429 | Plain `requests.get`, no cache, no status check, `Pool(4)` |
| Parses | schema.org microdata (`itemprop="tracks"`: `name`, `byArtist`, `genre`) | CSS classes (`track-row`, `artist`, `title`); DJ from `<h1>` |
| Columns | TrackName, Artist, Genre, Number (int), DJ, Date (ISO, from the URL) | Number (str), Artist, TrackName, DJ, Date (`"Mon DD, YYYY"`) |
| Output | `tracklist_1001_set_lists.csv`, the default input of `src/main.py` | `live_tracklist_set_lists.csv`, which nothing reads |

Only the 1001tracklists scraper feeds the pipeline today. The livetracklist scraper is an
earlier attempt whose output is unused. **Decision (2026-11-26): livetracklist is kept** and
ported as the second site adapter in stage 5. It adds coverage and is the first test that the
adapter interface works for a site other than 1001tracklists.

### Problems to fix
**1001tracklists scraper**
- `status_code = -1` (line 122) forces the fallback, so discovery always reads a hand-saved
  index page. Discovery has never been automated.
- A personal session cookie is committed to git (line 174). Remove it and treat it as leaked.
- Failures are silent:
  - a non-200 response parses `""` into an empty DataFrame;
  - a successful retry after a 429 isn't cached;
  - no date in the URL raises `IndexError`;
  - the `FileNotFoundError` path leaves `self.response` unset, so `get_set_information` raises
    `AttributeError`.
- The cache key is the set name with some characters stripped, so two sets with the same name
  overwrite each other's cache. The set URL and the site's set id are not kept.
- `logging.basicConfig(filename=...)` runs at import time and writes to the current directory,
  which is read-only on Lambda.
- "Boiler Room" is assumed in the index URL and in the "DJ @ Boiler Room" link-text format.

**livetracklist scraper**
- The `room` pattern matches any URL containing "room".
- `multiprocessing.Pool` fails on Lambda (no `/dev/shm`).

**Both**
- No source site, channel, set URL, scrape time or parser version in the output, so rows can't
  be traced or deduplicated across sources.
- Fetching and parsing happen in one step, so a parser fix means scraping everything again.

### Site terms
1001tracklists actively blocks automated access, and Lambda requests come from AWS data-centre
IP addresses, which sites block more readily. Before scaling up, check each site's terms and
`robots.txt`, and ask for access where it is needed. The design is slow and polite by default.
Rotating proxies or browser fingerprints to get around blocks is out of scope.

---

## Target design

### Fetch, then parse: three functions per site
Each website gets one adapter:

```
discover(channel)   -> list[SetRef]     # which sets exist on this channel
fetch(set_ref)      -> raw HTML         # stored unchanged in bronze; skipped if already stored
parse(html, set_ref) -> ParsedSet       # pure function: no network, no clock, no file system
```

- **`SetRef`:** `site`, `channel`, `site_set_id`, `set_url`, `set_title`. `site_set_id` is the
  site's own id for the set (for 1001tracklists, the id in the tracklist URL), never a name.
- **`ParsedSet`:** one set row and its track rows (the bronze contract, below), plus a list of
  parse warnings.
- **Why split them:** `parse` can be unit-tested on saved HTML, and it can be re-run over every
  stored page when a parser changes, with no requests to the site.
- **Channels are config, not code.** 1001tracklists has a "source" page per station or platform,
  so one adapter and one parser cover all of them:

```python
# src/scrapers/channels.py
CHANNELS = [
    Channel(site="1001tracklists", channel="boiler-room",
            index_url="https://www.1001tracklists.com/source/gpcruv/boiler-room/index.html"),
    # Channel(site="1001tracklists", channel="rinse-fm", index_url=...),
]
```

- Take the DJ, date and channel from the page's own metadata, not from the "DJ @ Boiler Room"
  link text, which only works for Boiler Room.

### Code layout (new code in `src/scrapers/`)
| File | Contents |
|---|---|
| `src/scrapers/models.py` | `Channel`, `SetRef`, `ParsedSet`, `SetRow`, `TrackRow` (dataclasses) and `BRONZE_SCHEMA_VERSION` |
| `src/scrapers/channels.py` | The channel config list |
| `src/scrapers/sites/onethousandone.py` | 1001tracklists adapter: `discover`, `fetch`, `parse` |
| `src/scrapers/sites/livetracklist.py` | livetracklist adapter: `discover` from the sitemap XML, `fetch`, `parse` (stage 5) |
| `src/scrapers/http.py` | One polite HTTP client: honest User-Agent, timeout, typed errors for 403/404/429/5xx. No sleeps; Step Functions does retries and waits |
| `src/scrapers/bronze_store.py` | Reads and writes the bronze layout (below) on a local folder or `s3://`, through one interface |
| `src/scrapers/quality.py` | Bronze data-quality checks (below) |
| `src/scrapers/handlers.py` | Thin Lambda entry points: `discover_handler`, `fetch_handler`, `parse_handler` |
| `src/scrapers/cli.py` | Runs the same steps locally: `uv run python -m src.scrapers.cli --channel boiler-room` |
| `tests/test_scrapers_*.py`, `tests/fixtures/scrapers/` | Parser tests on two or three saved pages, store tests on a temp folder, handler tests with `moto` |

The legacy scripts in `src/data_crawlers/` stay until stage 4 replaces them, then they are deleted.

### Step Functions flow

```
EventBridge schedule (weekly)
  └─► Step Functions: ScrapeChannel (one execution per channel, or a Map over CHANNELS)
        1. Discover λ      index page(s) → set_index for this run → S3
                           diff against set_keys already in bronze → to_fetch list → S3
        2. Distributed Map over to_fetch (ItemReader from S3), MaxConcurrency 1–2 per site
             └─► Fetch λ   one page → bronze/html/…   (skips if already stored)
                 Wait 3–5 s
                 Retry on 429/5xx: backoff 30 s × 2, max 4 attempts; 403/404 recorded, not retried
        3. Parse λ         every page fetched in this run → sets + set_tracks parquet
        4. Quality λ       bronze checks; a critical failure stops here
        5. Commit          write _manifest.json (the commit marker) → EventBridge event
                           → triggers the clean job (silver runId, backend_deisgn.md)
```

- **Step Functions:** an AWS service that runs a state machine (a JSON-defined workflow) and
  handles retries, waits and fan-out, so the Lambdas stay small.
- **Distributed Map:** a Map state that reads its item list from S3 instead of the state
  payload. The state payload is limited to 256 KB, too small for thousands of set refs.
- **Rate limiting lives in the state machine** (`MaxConcurrency`, `Wait`, `Retry`), not in
  `sleep` calls inside a Lambda, which you pay for.
- **Parse is batched.** One Parse Lambda per run writes one parquet file per table, instead of
  thousands of tiny files.
- **Incremental by default:** only new `set_key`s are fetched. Option `refetch_younger_than_days`
  (default 30) re-fetches recent sets, because tracklists get filled in after a set airs.
- **Re-parse mode:** a separate execution input `{mode: "reparse"}` skips steps 1–2 and parses
  every stored page with the current parser, writing a full run.
- **Lambda rules:** log to stdout (CloudWatch), write only to `/tmp` or S3, no `multiprocessing`,
  no secrets in code (none are needed today; if one is, it goes in Secrets Manager).

### Rough cost (per weekly run, ~3,000 sets on first load, ~50 new sets afterwards)
| Resource | Cost driver | Estimate |
|---|---|---|
| Step Functions (Standard) | State transitions, $0.025 per 1,000 | First load ≈ 15k transitions ≈ $0.40; weekly runs cents |
| Lambda | GB-seconds; mostly waiting on the network | Well within the free tier |
| S3 | Storage + requests | 3,000 gzipped pages ≈ 0.2 GB ≈ cents per month |
| CloudWatch Logs | Log volume | Set retention to 30 days |

---

## The bronze contract (scrapers ↔ storage ↔ clean job)
The bronze layer is the boundary between the scrapers (producers) and the clean job
(consumer). This section plays the same role for the data pipeline that the front end ↔ back
end contract plays for the site: either side can change its code freely as long as this holds.
A change to it is a contract change: bump `bronzeSchemaVersion`, update this section, the
writer (`src/scrapers/bronze_store.py`) and the reader (`src/utils/data_loading.py`) together.

### 1. Who owns what
| Scrapers (producers) | Clean job (consumer, `src/main.py` → silver) |
|---|---|
| Discovering sets per channel | Reading the current bronze view (part 5) |
| Fetching and storing raw HTML, unchanged | Typing, cleaning, artist merging (`clean_br_data`) |
| Parsing HTML into bronze rows (as-scraped text, plus the few parsed fields used in keys) | Deduplicating the same set across sites |
| Bronze data-quality checks; never committing a run that fails them | Silver data-quality checks; writing the silver `runId` and manifest |
| The run manifest (the commit marker) | Recording which bronze runs it read in the silver manifest |

The scrapers never clean names or merge artists. The clean job never makes requests to a site.

### 2. Storage layout
Everything is in the private bucket (`backend_deisgn.md`, Storage), with S3 versioning on.
Locally, the same layout sits under `data/bronze/` with the same keys.

```
bronze/html/site=<site>/set_id=<site_set_id>/fetched=<fetchedAt>.html.gz     immutable raw page
bronze/runs/site=<site>/channel=<channel>/run=<runId>/set_index.parquet       what discovery found
bronze/runs/site=<site>/channel=<channel>/run=<runId>/fetch_log.parquet       one row per fetch attempt
bronze/runs/site=<site>/channel=<channel>/run=<runId>/sets.parquet            one row per parsed set
bronze/runs/site=<site>/channel=<channel>/run=<runId>/set_tracks.parquet      one row per track in a set
bronze/runs/site=<site>/channel=<channel>/run=<runId>/quality.json            check results
bronze/runs/site=<site>/channel=<channel>/run=<runId>/_manifest.json          written last: the commit marker
```

- **Raw HTML is keyed by site and set id, not by channel.** A set can be listed on more than one
  channel page; its page is stored once.
- **A re-fetch adds a new object** (`fetched=<new time>`); nothing is overwritten. Parse uses
  the newest successful fetch.
- **`runId`** is the UTC start time of the execution, `20261125T060000Z`, the same format as the
  silver `runId`. The Step Functions execution name is the `runId`, so a run's logs, files and
  manifest share one id.
- **Partition folders** (`site=…/channel=…/run=…`) follow the Hive convention, so Athena or
  DuckDB can query bronze directly later without moving it.

### 3. Tables
All tables are parquet. Text is UTF-8 and stored as scraped (no case changes, no trimming
beyond whitespace at the ends). Parsed fields sit next to their raw text, so a parsing mistake
can be seen and fixed later.

**Keys**
- `set_key = "<site>:<site_set_id>"`, e.g. `1001tracklists:2x8kqf9t`. Unique per site, stable
  across runs. It replaces the name-based cache key.
- `track_key = (set_key, track_position)`.

**`set_index`**: one row per set found by discovery in this run.

| Column | Type | Notes |
|---|---|---|
| `set_key` | string, not null | |
| `site`, `channel` | string, not null | |
| `site_set_id`, `set_url`, `set_title` | string, not null | `set_title` as shown in the listing |
| `discovered_at` | timestamp (UTC), not null | |
| `action` | string, not null | `fetch` (new), `refetch` (recent), `skip` (already stored) |

**`fetch_log`**: one row per fetch attempt, including failures.

| Column | Type | Notes |
|---|---|---|
| `set_key`, `set_url` | string, not null | |
| `fetched_at` | timestamp (UTC), not null | |
| `http_status` | int, null | null for network errors |
| `outcome` | string, not null | `ok`, `not_found`, `blocked`, `rate_limited`, `error` |
| `s3_key` | string, null | the stored page, when `ok` |
| `payload_sha256` | string, null | of the decompressed body; spots unchanged re-fetches |
| `bytes` | int, null | |

**`sets`**: one row per parsed set.

| Column | Type | Notes |
|---|---|---|
| `set_key` | string, not null | primary key within a run |
| `site`, `channel`, `site_set_id`, `set_url` | string, not null | |
| `set_title_raw` | string, not null | the page's title |
| `dj_raw` | string, null | as on the page; may hold several names ("A b2b B") |
| `set_date_raw` | string, null | as on the page |
| `set_date` | date, null | parsed ISO date; null if `set_date_raw` doesn't parse (warning) |
| `venue_raw`, `event_raw` | string, null | when the page has them |
| `track_count` | int, not null | number of rows in `set_tracks` for this set |
| `source_s3_key` | string, not null | the HTML this row was parsed from |
| `fetched_at`, `parsed_at` | timestamp (UTC), not null | |
| `parser_version` | string, not null | e.g. `1001tracklists@3`; bumped on every parser change |
| `bronze_schema_version` | int, not null | |
| `parse_warnings` | list<string> | e.g. `missing_date`, `no_tracks` |

**`set_tracks`**: one row per track in a set.

| Column | Type | Notes |
|---|---|---|
| `set_key` | string, not null | foreign key to `sets` in the same run |
| `track_position` | int, not null | 1-based order on the page |
| `track_number_raw` | string, null | the number the site shows (can be blank or "w/") |
| `track_artist_raw` | string, null | |
| `track_name_raw` | string, null | including remix text, as shown |
| `genre_raw` | string, null | null when the site has no genre |
| `is_id` | bool, not null | the site marks the track as unidentified ("ID - ID") |

**`_manifest.json`**
```jsonc
{
  "bronzeSchemaVersion": 1,
  "runId": "20261125T060000Z",
  "mode": "incremental",              // incremental | reparse
  "site": "1001tracklists",
  "channel": "boiler-room",
  "startedAt": "…", "finishedAt": "…",
  "gitCommit": "a870791",
  "parserVersion": "1001tracklists@3",
  "counts": { "discovered": 3012, "fetched": 48, "fetchFailed": 2, "parsed": 48, "tracks": 912 },
  "quality": { "status": "pass", "warnings": 3 },   // details in quality.json
  "files": { "sets": { "path": "sets.parquet", "rows": 48, "sha256": "…" },
             "set_tracks": { "path": "set_tracks.parquet", "rows": 912, "sha256": "…" } }
}
```

### 4. What the scrapers guarantee for every committed run
- **Commit marker:** a run exists for the consumer only when `_manifest.json` is present. It is
  written last, after every file it lists has been written and its row count and SHA-256 checked.
  A run without a manifest is an aborted run and is ignored (and removed after 7 days).
- **Raw is immutable:** objects under `bronze/html/` are never overwritten or edited.
- **Idempotent:** re-running a step with the same input gives the same output. A fetch whose
  page is already stored is skipped; a re-run of Parse overwrites only its own uncommitted run.
- **Keys:** `set_key` is unique in `sets`; `(set_key, track_position)` is unique in
  `set_tracks`; every `set_tracks.set_key` is in `sets`; positions are 1..N with no gaps.
- **Nothing is dropped silently:** a page that fails to fetch is in `fetch_log`; a page that
  parses badly is in `sets` with `parse_warnings`. Counts in the manifest add up.
- **Provenance:** every row can be traced to its HTML (`source_s3_key`), its parser
  (`parser_version`) and its run.
- **Deterministic parsing:** the same HTML and parser version give the same rows.

### 5. How the clean job reads bronze
The clean job reads the **current bronze view**, not just the newest run:
1. List committed runs (those with a `_manifest.json`) for the channels it is configured for.
2. For each `set_key`, keep the rows from the run with the newest `fetched_at`; ties go to the
   newest `parser_version`, then the newest `runId`. A reparse run therefore replaces older
   parses of the same pages.
3. Join `sets` and `set_tracks`, and map to the legacy columns `clean_br_data` expects:

| Legacy column | From bronze |
|---|---|
| `DJ` | `sets.dj_raw` |
| `Date` | `sets.set_date` (ISO) |
| `Artist` | `set_tracks.track_artist_raw` |
| `TrackName` | `set_tracks.track_name_raw` |
| `Number` | `set_tracks.track_position` |
| `Genre` | `set_tracks.genre_raw` |

   The extra columns (`set_key`, `site`, `channel`, `set_url`) are passed through, so silver
   can deduplicate across sites and the time filter (README TODO 10) can group by set.
4. Record every bronze `runId` read (and its manifest SHA-256) in the silver `_manifest.json`.

The mapping lives in one function, `load_bronze_set_lists()` in `src/utils/data_loading.py`,
next to the existing `load_raw_set_lists()`, so `clean_br_data` itself doesn't change.

### 6. Versioning
- **`bronzeSchemaVersion`** is the shape and meaning of the bronze tables. Any change bumps it.
  The reader rejects versions it doesn't know, with a clear error. During a change, old runs
  stay readable by a per-version mapping in the reader, or a reparse rewrites them.
- **`parserVersion`** is per site and changes whenever the parser's output can change. It is not
  a contract change; a reparse run applies it to all stored pages.
- **Run ids** (`runId`) identify one scrape; silver `runId` and `graphVersion` downstream each
  record what they were built from, so any graph can be traced back to the pages it came from.

### 7. Data quality (bronze)
Checks are code in `src/scrapers/quality.py`, results in `quality.json` and summarised in the
manifest. **Critical** failures stop the run before the commit; **warnings** are recorded.

| Check | Level | Rule |
|---|---|---|
| Discovery found sets | critical | `discovered > 0`, and ≥ 90% of the previous run's count for the channel |
| Fetch success rate | critical | ≥ 90% of attempted fetches are `ok`; a lot of `blocked` usually means the site is refusing us |
| Pages parse | critical | ≥ 95% of fetched pages give at least one track; a drop usually means the site's HTML changed |
| Keys and positions | critical | the guarantees in part 4 |
| Missing dates | warning | `set_date` null for > 2% of sets |
| Unidentified tracks | warning | share of `is_id` tracks, reported per run |
| Unchanged re-fetches | info | re-fetches whose `payload_sha256` matches the previous fetch |

### 8. Retention
- `bronze/html/`: kept forever (small, and the only copy of the source). S3 versioning on.
- `bronze/runs/`: kept forever for committed runs; uncommitted runs deleted after 7 days.
- Migration: the existing `1001_tracklist_htmls/` cache is uploaded once into `bronze/html/`
  (with `fetched=` set to each file's modified time) and parsed by a first reparse run, so the
  history never needs scraping again.

---

## Implementation plan

| # | Stage | Outcome | Status |
|---|---|---|---|
| 1 | Make the current scraper safe | Cookie removed, discovery bug fixed, failures visible | |
| 2 | Extract the parser | Pure `parse` for 1001tracklists with fixture tests | |
| 3 | Adapters, channels and bronze store | The bronze contract written locally; clean job reads it | |
| 4 | AWS: Lambdas and Step Functions | Scheduled scraping into S3 bronze, via IaC | |
| 5 | More channels and sites | A second station live; livetracklist ported as the second site adapter | |
| 6 | Cross-site deduplication in silver | One set scraped from two sites counts once | |

### Stage 1: make the current scraper safe
Small edits to `src/data_crawlers/scrape_live_1001tracklist_data.py`; no restructuring.
- Remove the cookie and the browser-imitation headers; send an honest User-Agent naming the
  project. Rotate nothing: the cookie is a browser session, so log that browser out.
- Remove `status_code = -1`; when the request fails, fall back to the saved index **and log it
  as an error**.
- Make every failed set visible: record set name, URL and status in a failures list written next
  to the CSV, instead of empty DataFrames or `AttributeError`.
- Cache key: use the 1001tracklists set id from the URL, not the stripped name.
- Move `logging.basicConfig` under `if __name__ == "__main__":`.
- **Check:** run on the existing cache (no network). The row count matches the current
  `tracklist_1001_set_lists.csv` and the failures list is empty or explained.

### Stage 2: extract the parser
- `src/scrapers/models.py` and `src/scrapers/sites/onethousandone.py` with a pure
  `parse(html, set_ref) -> ParsedSet` (the bronze `sets` and `set_tracks` rows).
- `tests/fixtures/scrapers/`: two or three saved pages, gzipped (a normal set, a set with "ID"
  tracks, a set without a date in the URL).
- `tests/test_scrapers_parse.py`: expected rows for each fixture; positions 1..N; warnings
  for the missing date.
- Point the legacy script at the new parser, so both give the same output.
- **Check:** the legacy script's CSV is identical (row count and a hash of the sorted rows)
  before and after.

### Stage 3: adapters, channels and the bronze store (all local)
- `discover` and `fetch` for 1001tracklists; `channels.py`; `http.py`.
- `bronze_store.py` writing the layout in contract part 2 to `data/bronze/` (local) or
  `s3://` (same code path; `s3fs` added as a dependency).
- `quality.py` with the checks in part 7.
- `cli.py` to run discover → fetch → parse → quality → commit locally.
- One-off migration: load the existing HTML cache into `data/bronze/html/` and run a reparse.
- `load_bronze_set_lists()` in `src/utils/data_loading.py` (contract part 5), and a
  `--raw-source bronze` option in `src/main.py`.
- Tests: store round trip on a temp folder; commit marker (a run without a manifest is
  invisible); current-view selection (newest fetch wins); `moto` for the S3 path.
- **Check:** `uv run python -m src.main --raw-source bronze` gives the same cleaned parquet
  (row count, artist count) as the CSV path, apart from the extra columns.

### Stage 4: AWS
- Choose the infrastructure-as-code tool (open decision), then define: the private bucket
  prefixes, three Lambda functions (one container image or zip with shared code), the state
  machine, the EventBridge schedule, CloudWatch log retention, and an alarm on failed executions.
- IAM, least privilege:
  - Lambdas: `s3:GetObject`, `s3:PutObject`, `s3:ListBucket` on `bronze/*` only.
  - State machine: `lambda:InvokeFunction` on the three functions; `s3:GetObject` for the
    Distributed Map item list; `events:PutEvents` for the commit event.
- Dry run against a test channel with a handful of sets before the full first load.
- Show the IaC plan and costs before anything is deployed.
- **Check:** one full execution; manifest counts, `quality.json` passing, and the clean job run
  on the S3 bronze giving the same silver row count as stage 3.

### Stage 5: more channels and sites
- Add the next station's config entry; check its parse warnings on a sample before the full run.
- Port livetracklist as the second site adapter (`src/scrapers/sites/livetracklist.py`):
  - `discover`: read the sitemap index instead of the 13 hardcoded sitemap pages, and match
    sets by the page's source or channel metadata instead of the loose `boiler|room` URL
    pattern.
  - `parse`: the existing CSS-class logic as a pure function. `site_set_id` comes from the URL
    slug. Parse the `"Mon DD, YYYY"` date into `set_date`. `genre_raw` is always null.
  - Fixture tests as in stage 2; no `multiprocessing` (the Map state does the fan-out).
  - Delete `src/data_crawlers/scrape_live_tracklist_data.py` once the adapter's output passes
    the bronze checks.
- **Check:** the quality report per channel and per site; new artists appear in the graph
  export; sets found on both sites are counted by stage 6.

### Stage 6: cross-site deduplication (silver)
- The same set can be listed on two sites (or two channels). Match on
  `(normalised DJ, set_date, channel)` plus track overlap; keep one, record the mapping.
- This is a silver concern and belongs in the clean job, but it relies on the bronze columns
  from stage 3.
- **Check:** dedup stats (rows in vs out) with a threshold on how much may collapse.

---

## Open decisions
1. **Infrastructure as code:** Terraform or AWS CDK. One choice for the whole back end.
2. ~~**livetracklist:** port it as a second adapter, or delete it.~~ Kept (2026-11-26): ported
   in stage 5.
3. **First stations after Boiler Room:** which ones, and are they all on 1001tracklists?
4. **Bronze in Postgres as well?** This design keeps bronze as parquet in S3, matching the
   silver layout in `backend_deisgn.md`. Loading it into Postgres bronze tables is only worth it
   when something needs SQL over it at request time; Athena or DuckDB can query the parquet
   until then.
5. **Site permission:** whether to contact 1001tracklists before scheduled scraping.

## Decision log
| Date | Decision |
|---|---|
| 2026-11-25 | Scrapers split into discover / fetch / parse per site, channels as config, Lambda + Step Functions (Distributed Map; rate limits and retries in the state machine). Bronze contract: immutable raw HTML keyed by site set id, per-run parquet (`set_index`, `fetch_log`, `sets`, `set_tracks`) committed by `_manifest.json`; the clean job reads the current view. |
| 2026-11-26 | livetracklist kept: ported as the second site adapter in stage 5 (sitemap discovery, pure parser, fixture tests); the legacy script is deleted once the adapter passes the bronze checks. |
