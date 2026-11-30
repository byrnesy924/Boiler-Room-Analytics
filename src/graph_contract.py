"""Graph contract v1, Python side: constants, the version id, and a reader that parses a graph
file and checks its invariants.

Dependency-light on purpose (json and hashlib only): the exporter (writer), the publish gate and
the chat Lambda (readers) all import it, and the Lambda shouldn't need pandas or igraph to load
a graph. The TypeScript side is ``web/src/datasource/contract.ts``; the golden file
``docs/contract/graph.v1.sample.json`` keeps the two in step.

The reader checks **invariants** (rules any valid file obeys, whatever the data), not the full
field-by-field schema: the exporter builds those fields with fixed types, and the golden-file
tests catch code that changes them. See docs/pipeline_map.md, "Which checks run when".
"""

import hashlib
import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime

SCHEMA_VERSION = 1
KNOWN_SCHEMA_VERSIONS = frozenset({SCHEMA_VERSION})
EDGE_TYPES = ("played", "remixed", "collab", "b2b")

# Excluded from the content hash: they change on every run even when the data doesn't.
UNHASHED_FIELDS = ("generatedAt", "graphVersion")
GRAPH_VERSION_RE = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{8}$")


class ContractError(ValueError):
    """The file is not a valid graph; ``problems`` lists every broken invariant."""

    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__("Invalid graph: " + "; ".join(problems))


def content_hash(payload: Mapping) -> str:
    """SHA-256 (hex) of the payload's meaning: canonical JSON (sorted keys, no whitespace,
    UTF-8) without ``UNHASHED_FIELDS``. The same data always gives the same hash."""
    body = {k: v for k, v in payload.items() if k not in UNHASHED_FIELDS}
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def graph_version(generated_at: datetime, payload: Mapping) -> str:
    """``<UTC time, compact ISO>-<sha8>``, e.g. ``20261123T100000Z-3fa91c2e``. No colons, so it
    is safe as a file and folder name on every OS; sorts by time."""
    stamp = generated_at.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{content_hash(payload)[:8]}"


def sha8(graph_version_id: str) -> str:
    """The content part of a graph version: equal for graphs with identical data."""
    return graph_version_id.rsplit("-", 1)[-1]


def find_problems(payload: object) -> list[str]:
    """Every broken invariant (empty list if the graph is valid). Never raises."""
    if not isinstance(payload, dict):
        return ["the file is not a JSON object"]
    version = payload.get("schemaVersion")
    if version not in KNOWN_SCHEMA_VERSIONS:
        return [f"unknown schemaVersion {version!r} (known: {sorted(KNOWN_SCHEMA_VERSIONS)})"]
    nodes, edges = payload.get("nodes"), payload.get("edges")
    if not isinstance(nodes, list) or not isinstance(edges, list):
        return ["nodes and edges must be lists"]

    problems = []
    gv = payload.get("graphVersion")
    if not isinstance(gv, str) or not GRAPH_VERSION_RE.match(gv):
        problems.append(f"graphVersion {gv!r} is missing or not <YYYYMMDDTHHMMSSZ>-<8 hex>")
    elif sha8(gv) != content_hash(payload)[:8]:
        problems.append(f"graphVersion {gv} doesn't match the content (the file was changed)")

    ids = [n.get("id") if isinstance(n, dict) else None for n in nodes]
    if any(not isinstance(i, str) or not i for i in ids):
        problems.append("every node needs a non-empty string id")
    seen, duplicates = set(), set()
    for i in ids:
        (duplicates if i in seen else seen).add(i)
    if duplicates:
        problems.append(f"duplicate node ids: {sorted(map(str, duplicates))[:5]}")

    dangling = {
        end
        for e in edges if isinstance(e, dict)
        for end in (e.get("source"), e.get("target")) if end not in seen
    }
    if dangling:
        problems.append(f"edges point at missing nodes: {sorted(map(str, dangling))[:5]}")

    stats = payload.get("stats") or {}
    if stats.get("nodes") != len(nodes) or stats.get("edges") != len(edges):
        problems.append(
            f"stats say {stats.get('nodes')} nodes / {stats.get('edges')} edges, "
            f"file has {len(nodes)} / {len(edges)}"
        )
    return problems


def load_graph(data: bytes) -> dict:
    """Parse a graph file and check its invariants. Raises ``ContractError`` if it is invalid.
    Used by the publish gate and by the chat Lambda's loader."""
    try:
        payload = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise ContractError([f"not valid UTF-8 JSON: {err}"]) from err
    if problems := find_problems(payload):
        raise ContractError(problems)
    return payload
