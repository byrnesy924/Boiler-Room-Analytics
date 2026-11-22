# Backend design document
Live document to be edited through development. Holds the goals, architcture, Tech stack, and implementation plan

# Goals
TODO


# Architecture


# Tech Stack


# Implementation plan / approach
- Make sure back end matches the contract created by the front end in [front_end_design.md](front_end_design.md); see the contract below.

# TODO
1. **Periodic fresh community detection.**
   - The web export warm-starts communities (Leiden from last run's membership) so the map stays stable across data refreshes. Warm-started communities drift slowly from what a fresh detection would find.
   - Every few months, schedule a fresh run: `uv run python -m src.export_web_graph --fresh-communities`. The layout still warm-starts, so the map moves little. Run it early if the warm partition's modularity falls clearly below a fresh run's.
   - Keep `--relayout` (fresh communities and fresh layout) for deliberate map redesigns only.
   - Persist `layout_state.json` between runs: the warm start depends on it.
   - See README TODO 11 and front_end_design.md, 3.3.
2. Publish the graph artifact to S3/CloudFront: versioned immutable paths plus a `latest.json` pointer (contract part 2).
3. Time-range endpoint for the front-end time filter (README TODO 10, contract part 5).

# Front end ↔ back end contract
**Kept identical in `docs/front_end_design.md` and `docs/backend_deisgn.md`; change both
together.** Status: parts 1–4 are in force today; the local exporter plays the back end.
Part 5 (the API) is proposed for stages 5–7.

### 1. Who owns what
| Back end (Python, offline jobs) | Front end (`web/`, browser) |
|---|---|
| Scraping, cleaning, artist merging | Rendering (Sigma.js), interaction, search |
| Edges and their types/weights (`src/network_analytics.py`) | Level of detail: which edges and labels show at which zoom |
| Communities (`src/web_communities.py`) and layout (`src/web_layout.py`) | Colours, theme, island labels and links drawn from the payload |
| The layout state (`layout_state.json`): private, never served | Validating every payload before use (`web/src/datasource/contract.ts`) |
| Publishing the graph artifact | Reading it only through `GraphSource` (`web/src/datasource/source.ts`) |

The front end never computes edges, communities or positions. If a feature needs one of them
(e.g. the time filter), the back end provides it.

### 2. The graph artifact
- **Payload:** graph contract v1 (`docs/front_end_design.md`, section 1.1). The reference
  implementation is `src/export_web_graph.py`; the front end's validator is the valibot schema in
  `web/src/datasource/contract.ts`.
- **Delivery now:** one JSON file, fetched from `VITE_GRAPH_URL` (default `/data/graph.v1.json`).
- **Delivery with the back end (proposed):** object storage behind a CDN.
  - Each artifact is immutable at a versioned path, `graph/v1/<generatedAt>.json`, and is cached forever.
  - A small pointer, `graph/v1/latest.json` = `{ "url", "generatedAt", "sha256" }`, has a short cache. The front end reads the pointer first.
- **HTTP:** GET only; `Content-Type: application/json`, UTF-8; gzip or brotli; CORS allows the
  front end's origin only.

### 3. What the back end guarantees for every artifact
- It validates against its `schemaVersion` before publishing; the same contract tests run on both sides.
- Node `id`s are unique and non-empty, and every edge end is a node.
  - Today an `id` is the artist name. Stable artist IDs come with README TODO 6, which is a contract change.
- **Deterministic and stable:**
  - The same input gives the same artifact, apart from `generatedAt` (`SEED=42`).
  - Communities and layout warm-start from the previous run, so a refresh moves the map as little as the data allows.
- **`community` is a rank by size within one export, not a stable ID.** A stable island key
  (`communityKey`, already kept in the layout state) is planned for v2, so colours, labels and
  bookmarks survive refreshes.
- **Size:** the full graph stays under ~5 MB gzip (0.45 MB today). Beyond that, tiered loading (part 5).

### 4. Versioning and the refresh cycle
- **`schemaVersion`:** any change to shape or meaning bumps it. The front end rejects versions it
  doesn't know, with a clear error. During a change, the back end publishes the old and new
  versions side by side until the front end has switched.
- **Every data refresh:**
  - rebuild edges;
  - re-detect communities with Leiden, warm-started from the previous membership;
  - warm-start the layout;
  - publish the artifact and save the layout state.
  - Record the exporter's stability line (islands kept, core artists unmoved) with the run.
- **Every few months: fresh communities** (`--fresh-communities`).
  - Why: warm starts drift slowly from what a fresh detection would find.
  - The layout still warm-starts, so islands that survive keep their place.
  - Also do it early if the warm partition's modularity falls clearly below a fresh run's.
- **A full relayout** (`--relayout`) happens only for a deliberate map redesign: everyone's
  mental map resets.

### 5. API (proposed, stages 5–7)
- Same node and edge records as v1, under `/api/v1/`.
- Responses for one artifact version are immutable, with an `ETag`.
- Errors return the HTTP status plus `{ "error": { "code", "message" } }`. The front end maps them to its `GraphLoadError` kinds (`network`, `http`, `parse`, `schema`, `version`).

| Endpoint | Returns | Front-end use |
|---|---|---|
| `GET /graph/overview` | top artists per community + island-to-island links | first paint at 10× size |
| `GET /communities/{key}` | one island's nodes and internal edges | zooming into an island |
| `GET /nodes/{id}/neighbourhood?depth=1` | ego graph | selection, chat focus |
| `GET /graph?from=YYYY-MM-DD&to=YYYY-MM-DD` | edges re-weighted over the date range; positions from the base map | time filter (README TODO 10) |
| `POST /chat` | streamed answer (SSE) citing node/edge `id`s | GraphRAG chat |

`StaticFileSource` stays for v1. `ApiGraphSource` adds `loadOverview()`, `loadCommunity(key)`
and `loadNeighbourhood(id, depth)` behind the same `GraphSource` seam.
