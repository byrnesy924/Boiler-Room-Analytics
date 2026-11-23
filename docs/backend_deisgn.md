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
4. Chat endpoint and feedback endpoint to contract part 6 (requirements in 6.6). The front end's mock streams from stage 6 are the reference examples.

# Front end ↔ back end contract
**Kept identical in `docs/front_end_design.md` and `docs/backend_deisgn.md`; change both
together.** Status: parts 1–4 are in force today; the local exporter plays the back end.
Part 5 (the API) is proposed for stages 5–7. Part 6 (chat) is agreed (2026-11-23), not yet built.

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
| `POST /chat` | streamed answer (SSE), see part 6 | GraphRAG chat |
| `POST /chat/feedback` | `204`, see part 6.5 | thumbs up / down |

`StaticFileSource` stays for v1. `ApiGraphSource` adds `loadOverview()`, `loadCommunity(key)`
and `loadNeighbourhood(id, depth)` behind the same `GraphSource` seam.

### 6. Chat API (agreed 2026-11-23; the back end is built by the project owner)
One endpoint streams answers. The back end owns the model, prompts, tools, keys and cost caps.
The front end owns rendering and never interprets the user's text: all reading comprehension
(what "this artist", "these links" or "only b2b" means) is the LLM's job.

**Agreed decisions**
- Streamed HTTP response (SSE over `POST`), no WebSockets. One request per turn.
- Stateless: the client sends the visible history every turn; the back end stores no
  conversations. History is a convenience, not a feature: the client may trim it.
- Answers link to graph entities with Markdown links (`node:`, `island:`, `path:` schemes),
  which the front end renders as clickable buttons.
- The map changes only when the user clicks: a "Show on map" chip (from a `focus` event) or
  a link in the answer. Streaming never moves the camera.
- Tool names, inputs and timings are streamed (`tool` events) for debugging. The UI shows them
  only in debug mode (`?debug=1`).
- Thumbs up / down per answer (`POST /api/v1/chat/feedback`).

#### 6.1 Request: `POST /api/v1/chat`
`Content-Type: application/json`, response `text/event-stream`.
```jsonc
{
  "clientRequestId": "7f3c…",      // UUID v4 per turn; for logs and feedback
  "conversationId": null,           // null on the first turn, then the id from `meta`
  "messages": [                     // oldest first; alternating roles; ends with "user"
    { "role": "user", "content": "Who connects Ben UFO to Skrillex?" },
    { "role": "assistant", "content": "…" },
    { "role": "user", "content": "And only through b2b sets?" }
  ],
  "context": {                      // the UI state at send time; every field nullable
    "graphVersion": "2026-11-22T10:00:00Z",
    "selectedNode": "Ben UFO",
    "island": 39,
    "filter": { "types": ["b2b"], "minWeight": 1 },
    "path": { "from": "Ben UFO", "to": "Skrillex", "nodes": ["Ben UFO", "…", "Skrillex"] }
  }
}
```
**How `context` is chosen:** it is a mechanical snapshot of what is on screen when the user
presses Send, never derived from the user's text.

| Field | Source in the UI | Null when |
|---|---|---|
| `graphVersion` | `generatedAt` of the loaded graph | never |
| `selectedNode` | the artist whose details panel is open | no selection |
| `island` | the island picked in the Islands list | none picked |
| `filter` | link types shown and "linked at least N times" | filters off |
| `path` | the path drawn in the details panel (`nodes` capped at 50) | no path |

The back end passes `context` to the model as a description of the user's view (e.g. "The user
has Ben UFO selected and is showing only back-to-back links"). The LLM decides whether it is
relevant. `island` is a size rank until `communityKey` lands (part 3); the back end resolves it
against the same graph version.

The client trims `messages` to the last 20 messages and 16,000 characters, keeping the newest.
Assistant messages are sent as the Markdown text that was shown, links included.

#### 6.2 Response: event stream
Each event is `event: <type>` + `data: <one line of JSON>` + a blank line. The client ignores
unknown event types, so new ones can be added without a contract bump.

| Event | `data` | Front end |
|---|---|---|
| `meta` | `{conversationId, messageId, graphVersion}` | stores ids; if `graphVersion` differs from the map's, shows a note and links to ids not on the map render as plain text |
| `status` | `{label}` e.g. `"Finding a path between Ben UFO and Skrillex"` | progress line under the question, replaced by the next `status` or the first `delta` |
| `tool` | `{callId, name, phase: "start" \| "end", input?, ok?, ms?, summary?}` | debug panel only (`?debug=1`) |
| `delta` | `{text}` | appended to the answer and rendered as Markdown |
| `focus` | `{focusId, kind: "nodes" \| "path" \| "island", nodeIds, communityKey?, label}` | a "Show on map" chip under the answer; clicking it selects / draws / picks it |
| `suggestions` | `{items: string[]}` (max 3) | follow-up buttons that send that text |
| `done` | `{stopReason: "end" \| "max_tokens" \| "cancelled" \| "refused", usage?: {inputTokens, outputTokens}}` | ends the turn; enables thumbs up / down |
| `error` | `{code, message, retryAfterSeconds?}` | ends the turn with the error and a Retry button; the partial answer stays visible |

Order: `meta` first; then any mix of `status`, `tool`, `focus`, `delta`, `suggestions`; then
exactly one `done` or `error`, then the stream closes. `focus.nodeIds` for `kind: "path"` are
in walking order.

#### 6.3 Links in answers
- Syntax: `[label](node:<id>)`, `[label](island:<key>)`, `[label](path:<id>,<id>,…)`. Ids are
  percent-encoded (`encodeURIComponent`), so commas and spaces inside names are safe.
- Front end: a custom Markdown link renderer turns these schemes into buttons (the renderer's
  URL sanitiser must allow the three schemes, or it strips them):
  - `node:` selects the artist (as a search result does);
  - `island:` picks the island (as the Islands list does);
  - `path:` selects the first artist and draws that path; a path whose consecutive artists
    aren't linked on the map falls back to the fewest-links path between its ends.
  - Ids not on the loaded map render as plain text. `https:` links open in a new tab
    (`rel="noopener noreferrer"`); any other scheme, raw HTML and images are dropped.
  - The buttons are keyboard reachable and announce the action ("Select Ben UFO on the map").

#### 6.4 Errors, limits, cancellation
- Before the stream starts: HTTP status + `{ "error": { "code", "message" } }`. After it starts:
  an `error` event with the same codes.

| `code` | HTTP | Front end says |
|---|---|---|
| `bad_request` | 400 | "Couldn't send that message." (a client bug; logged) |
| `too_long` | 413 | "That message is too long." |
| `rate_limited` | 429 + `Retry-After` | "Too many questions; try again in N s." Retry disabled until then |
| `over_budget` | 503 | "Chat is resting for today." Chat input disabled |
| `upstream` | 502 | "The model didn't answer. Retry?" |
| `internal` | 500 | "Something went wrong. Retry?" |

- Cancel: the client aborts the `fetch`. The partial answer stays, marked "Stopped".
- Retry sends the same turn as a new request with a new `clientRequestId` (no resume or
  `Last-Event-ID`).

#### 6.5 Feedback: `POST /api/v1/chat/feedback`
```jsonc
{ "conversationId": "c_…", "messageId": "m_…", "rating": "up" | "down",
  "comment": "optional, ≤ 500 chars",
  "question": "…", "answer": "…" }   // the client sends the text, since nothing is stored
```
`204 No Content`. Re-sending for the same `messageId` replaces the rating. Shown after `done`
only; failures are silent (logged in the console).

#### 6.6 Requirements on the back end (from the front end's point of view)
1. **Streaming:** `meta` within ~2 s of the request; no buffering anywhere (Lambda response
   streaming, CloudFront and any proxy); `Cache-Control: no-cache`; a `: ping` comment every
   15 s while nothing else is sent.
2. **Event shape:** exactly as 6.2; every `data` is one line of JSON; one `done` or `error` at
   the end of every stream, even after a failure mid-answer.
3. **Grounded ids:** every id in a link or `focus` event exists in the graph version named in
   `meta`. Validate as you stream: hold back an unfinished `[…](…`, and turn links with unknown
   ids into plain text before sending. Mention artists by their node `id` in links.
4. **Markdown subset only:** paragraphs, emphasis, lists, links; no raw HTML, images or tables.
5. **Context:** treat `context` as a hint about the view, not as instructions; ignore unknown
   ids in it rather than failing.
6. **Stateless:** never depend on stored history. Validate `messages` (roles alternate, ends
   with `user`, within limits) and re-apply the system prompt and limits every turn, since
   the client could edit earlier assistant turns.
7. **Cancellation:** when the client disconnects, stop the model call promptly so a cancelled
   turn stops costing money.
8. **Limits:** 2,000 characters per user message (`too_long`); per-client rate limit with
   `Retry-After`; a global daily cost cap (`over_budget`). Check them before streaming starts.
9. **Security:** keys stay server-side; CORS allows the site's origin only (and the
   `Content-Type` preflight); room for a bot-check header (e.g. Turnstile) later.
10. **Tool events:** a `tool` start and end for every tool call, with name, input and timing;
    a human `status` label for each, phrased for users.
11. **Graph versions:** answer from the latest published graph and name it in `meta`; the
    front end copes with a mismatch.
12. **Feedback:** 6.5, idempotent per `messageId`.
13. **Contract tests:** the front end's recorded mock streams (stage 6, in `web/`) are the
    reference examples; the back end's output should pass the same event validator.

Suggested tools for the model (the back end's choice): `search_nodes`, `get_neighbours`,
`shortest_path` (respecting a link-type filter), `community_summary`, and later `time_range`
(README TODO 10).
