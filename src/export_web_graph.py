"""Export the graph as the versioned JSON contract read by the web front end (``web/``).

Contract: docs/front_end_design.md, section "1.1 Graph contract v1". Any change to the shape of
the output is a contract change: bump ``SCHEMA_VERSION`` and update the doc and
``web/src/data/contract.ts`` together.

Edges and communities come from ``src/network_analytics.py`` (no edge logic lives here). Layout is
computed offline so the browser does no heavy work and renders identically every time.

Run: ``uv run python -m src.export_web_graph``
"""

import json
import random
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from src.config import SEED
from src.network_analytics import assign_communities, create_edglist
from src.utils.data_loading import PATHS

SCHEMA_VERSION = 1
EDGE_TYPES = ("played", "remixed", "collab", "b2b")
COORD_BOUND = 1000.0  # positions are scaled into [-COORD_BOUND, COORD_BOUND]

Positions = Mapping[str, tuple[float, float]]
Layout = Callable[[pd.DataFrame, Sequence[str]], Positions]


def undirected_weights(edges: pd.DataFrame) -> pd.DataFrame:
    """One row per unordered node pair (A < B) with Weight summed across edge types."""
    s, t = edges["Source"], edges["Target"]
    first = s < t
    pairs = pd.DataFrame(
        {"A": s.where(first, t), "B": t.where(first, s), "Weight": edges["Weight"]}
    )
    return pairs.groupby(["A", "B"], as_index=False)["Weight"].sum()


def igraph_layout(edges: pd.DataFrame, node_ids: Sequence[str], seed: int = SEED) -> Positions:
    """Seeded DrL layout (igraph, C implementation; built for graphs with 10k+ nodes).

    Direction is ignored for layout: two artists are pulled together however they are linked.
    """
    import igraph as ig  # imported here: only the exporter needs it, not the rest of src/

    index = {node: i for i, node in enumerate(node_ids)}
    pairs = undirected_weights(edges)
    graph = ig.Graph(
        n=len(node_ids), edges=list(zip(pairs["A"].map(index), pairs["B"].map(index), strict=True))
    )
    ig.set_random_number_generator(random.Random(seed))
    coords = graph.layout_drl(weights=pairs["Weight"].astype(float).tolist())
    return {
        node: (float(x), float(y)) for node, (x, y) in zip(node_ids, coords.coords, strict=True)
    }


def scale_positions(
    positions: Positions, bound: float = COORD_BOUND
) -> dict[str, tuple[float, float]]:
    """Centre the bounding box on the origin, scale (keeping aspect ratio) so the farthest
    coordinate is ``bound``, and round to 2 dp to keep the file small."""
    if not positions:
        return {}
    xy = np.array(list(positions.values()), dtype=float)
    xy -= (xy.min(axis=0) + xy.max(axis=0)) / 2
    extent = np.abs(xy).max()
    if extent > 0:
        xy *= bound / extent
    return {
        node: (round(x, 2), round(y, 2))
        for node, (x, y) in zip(positions, xy.tolist(), strict=True)
    }


def weighted_degree(edges: pd.DataFrame) -> pd.Series:
    """Sum of Weight over every edge touching the node (in + out, all types)."""
    ends = pd.concat(
        [
            edges[["Source", "Weight"]].rename(columns={"Source": "Node"}),
            edges[["Target", "Weight"]].rename(columns={"Target": "Node"}),
        ]
    )
    return ends.groupby("Node")["Weight"].sum()


def node_size(degree: int) -> float:
    """Display size from weighted degree; log so hubs don't swamp the canvas (tune in stage 3)."""
    return round(1 + 2 * float(np.log1p(degree)), 2)


def build_web_graph(
    df: pd.DataFrame,
    layout: Layout = igraph_layout,
    source: str = "cleaned_boiler_room_data.parquet",
    generated_at: datetime | None = None,
) -> dict:
    """Build the contract-v1 payload from the cleaned track table. Pure apart from ``layout``.

    Nodes are ordered by weighted degree (descending, then name), so the most connected
    artists come first; later tiered loading can take a prefix as the overview.
    """
    edges, nodes = create_edglist(df)
    edges, nodes = assign_communities(edges, nodes)
    degree = weighted_degree(edges)
    nodes = nodes.assign(Degree=nodes["Node"].map(degree).astype(int))
    nodes = nodes.sort_values(["Degree", "Node"], ascending=[False, True], ignore_index=True)

    positions = scale_positions(layout(edges, nodes["Node"].tolist()))
    node_records = [
        {
            "id": row.Node,
            "label": row.Node,
            "x": positions[row.Node][0],
            "y": positions[row.Node][1],
            "size": node_size(row.Degree),
            "community": int(row.LouvainCommunity),
            "communitySize": int(row.CommunitySize),
            "degree": int(row.Degree),
        }
        for row in nodes.itertuples(index=False)
    ]
    edge_records = [
        {"source": s, "target": t, "type": et, "weight": int(w)}
        for s, t, et, w in edges[["Source", "Target", "EdgeType", "Weight"]].itertuples(
            index=False, name=None
        )
    ]
    generated_at = generated_at or datetime.now(UTC)
    return {
        "schemaVersion": SCHEMA_VERSION,
        "generatedAt": generated_at.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "source": source,
        "stats": {
            "nodes": len(node_records),
            "edges": len(edge_records),
            "communities": int(nodes["LouvainCommunity"].nunique()),
        },
        "nodes": node_records,
        "edges": edge_records,
    }


def write_web_graph(payload: dict, path: Path) -> None:
    """Compact UTF-8 JSON (names keep their accents; no whitespace)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))


if __name__ == "__main__":
    import gzip

    df = pd.read_parquet(PATHS.processed.cleaned_boiler_room_data_parquet)
    payload = build_web_graph(df)
    out = PATHS.processed.web_graph
    write_web_graph(payload, out)
    raw = out.read_bytes()
    print(
        f"Wrote {out} | stats {payload['stats']} | "
        f"{len(raw) / 1e6:.2f} MB raw, {len(gzip.compress(raw)) / 1e6:.2f} MB gzip"
    )
