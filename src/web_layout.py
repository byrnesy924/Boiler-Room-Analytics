"""Community-islands layout for the web graph (docs/front_end_design.md, stage 3).

Built to stay fast and readable as the graph grows (~10x today's 10k nodes):

1. **Community map.** Collapse each Louvain community to one node (edge weight = total weight
   between communities) and lay that small graph out, so related communities sit together.
2. **Islands.** Lay out each community's *core* (non-leaf) nodes on their own, scaled into a
   circle whose area is proportional to the community's size. Many small layouts instead of
   one huge one: cost grows roughly linearly with the number of communities.
3. **Leaves.** Nodes with a single neighbour (about a third of all nodes) are not laid out by
   force; they are placed on a ring around that neighbour, so they never bury hubs.
4. **Separation.** Island circles are pushed apart until none overlap.

Everything is seeded (``SEED``), so the same input always gives the same picture.
"""

import random
from collections import defaultdict

import numpy as np
import pandas as pd

from src.config import SEED

Positions = dict[str, tuple[float, float]]

ISLAND_GAP = 0.45  # empty space between islands, as a fraction of the smaller radius
LEAF_RING_GAP = 0.35  # arc length between neighbouring leaves on a ring, in node spacings
GRAVITY = 0.05  # pull of each node towards its island centre, relative to the median edge
PACKING_PULL = 0.02  # per-iteration pull of islands towards the map centre while packing
MAP_SPREAD = 0.35  # initial size of the community map vs islands' total radius (then de-overlapped)


def undirected_weights(edges: pd.DataFrame) -> pd.DataFrame:
    """One row per unordered node pair (A < B) with Weight summed across edge types."""
    s, t = edges["Source"], edges["Target"]
    first = s < t
    pairs = pd.DataFrame(
        {"A": s.where(first, t), "B": t.where(first, s), "Weight": edges["Weight"]}
    )
    return pairs.groupby(["A", "B"], as_index=False)["Weight"].sum()


def neighbour_table(pairs: pd.DataFrame) -> pd.DataFrame:
    """Both directions of every undirected pair: columns Node, Other, Weight."""
    return pd.concat(
        [
            pairs.rename(columns={"A": "Node", "B": "Other"}),
            pairs.rename(columns={"B": "Node", "A": "Other"}),
        ],
        ignore_index=True,
    )


def split_leaves(pairs: pd.DataFrame) -> dict[str, str]:
    """Map each leaf to its only neighbour. A leaf is a degree-1 node whose neighbour has
    degree > 1 (in an isolated pair, neither end is a leaf, so both get laid out)."""
    both = neighbour_table(pairs)
    degree = both.groupby("Node").size()
    single = both[both["Node"].map(degree).eq(1) & both["Other"].map(degree).gt(1)]
    return dict(zip(single["Node"], single["Other"], strict=True))


def _fr_layout(n: int, edges: list[tuple[int, int]], weights: list[float], rng) -> np.ndarray:
    """Seeded Fruchterman-Reingold (igraph, C). Returns an (n, 2) array centred on the origin,
    scaled so 90% of points lie within distance 1 (the rest are pulled in to distance 1).

    A hidden centre node is linked weakly to every node ("gravity"), so weakly connected nodes
    (e.g. a hub whose neighbours are mostly leaves) stay inside the island instead of drifting
    to the rim, and disconnected pieces don't fly apart.
    """
    import igraph as ig  # imported here: only the exporter needs it

    if n == 1:
        return np.zeros((1, 2))
    ig.set_random_number_generator(rng)
    centre = n
    gravity_edges = [(i, centre) for i in range(n)]
    base_weights = weights or [1.0] * len(edges)
    gravity = GRAVITY * float(np.median(base_weights)) if base_weights else GRAVITY
    graph = ig.Graph(n=n + 1, edges=edges + gravity_edges)
    coords = graph.layout_fruchterman_reingold(
        weights=base_weights + [gravity] * n, niter=500
    ).coords
    xy = np.array(coords[:n])
    xy -= np.median(xy, axis=0)
    dist = np.linalg.norm(xy, axis=1)
    extent = np.quantile(dist, 0.9)
    if extent <= 0:
        return xy
    xy /= extent
    # Squash the outer 10% radially into the unit circle so no node leaves its island.
    dist = np.linalg.norm(xy, axis=1)
    outside = dist > 1
    xy[outside] /= dist[outside, None]
    return xy


def separate_circles(
    centres: np.ndarray,
    radii: np.ndarray,
    gap: float = ISLAND_GAP,
    iterations: int = 600,
    packing_iterations: int = 400,
) -> np.ndarray:
    """Pack circles: for the first ``packing_iterations``, pull everything gently towards the
    centre (compacts the map, which pushing alone leaves full of gaps) while pushing overlaps
    apart; then only push until nothing overlaps. Vectorised; fine for a few thousand islands.
    """
    xy = centres.astype(float).copy()
    n = len(xy)
    if n < 2:
        return xy
    for step in range(iterations):
        packing = step < packing_iterations
        if packing:
            xy -= (xy - np.average(xy, axis=0, weights=radii**2)) * PACKING_PULL
        delta = xy[:, None, :] - xy[None, :, :]
        dist = np.linalg.norm(delta, axis=-1)
        np.fill_diagonal(dist, np.inf)
        needed = radii[:, None] + radii[None, :] + gap * np.minimum(radii[:, None], radii[None, :])
        overlap = np.clip(needed - dist, 0, None)
        if not overlap.any() and not packing:
            break
        direction = delta / np.where(dist > 1e-9, dist, 1)[..., None]
        # Coincident centres: nudge along a fixed, deterministic direction.
        direction[dist <= 1e-9] = (1.0, 0.0)
        # Smaller islands move more than big ones.
        share = radii[None, :] / (radii[:, None] + radii[None, :])
        xy += (direction * (overlap * share)[..., None]).sum(axis=1) * 0.5
    return xy


def community_layout(edges: pd.DataFrame, nodes: pd.DataFrame, seed: int = SEED) -> Positions:
    """Positions for every node in ``nodes`` (columns Node, LouvainCommunity)."""
    rng = random.Random(seed)
    pairs = undirected_weights(edges)
    community = dict(zip(nodes["Node"], nodes["LouvainCommunity"], strict=True))
    leaf_parent = split_leaves(pairs)
    core_pairs = pairs[~pairs["A"].isin(leaf_parent) & ~pairs["B"].isin(leaf_parent)]

    members: dict[int, list[str]] = defaultdict(list)
    for node in nodes["Node"]:  # node order is deterministic (sorted by the exporter)
        members[community[node]].append(node)
    communities = sorted(members)

    # 1. Community map, weighted by edges between communities.
    index_c = {c: i for i, c in enumerate(communities)}
    cross = pairs.assign(CA=pairs["A"].map(community), CB=pairs["B"].map(community))
    cross = cross[cross["CA"] != cross["CB"]]
    lo, hi = cross[["CA", "CB"]].min(axis=1), cross[["CA", "CB"]].max(axis=1)
    meta = cross.assign(CA=lo, CB=hi).groupby(["CA", "CB"], as_index=False)["Weight"].sum()
    meta_xy = _fr_layout(
        len(communities),
        [(index_c[a], index_c[b]) for a, b in zip(meta["CA"], meta["CB"], strict=True)],
        np.log1p(meta["Weight"]).tolist(),
        rng,
    )

    # Island radius: area proportional to member count (leaves included).
    radii = np.array([np.sqrt(len(members[c])) for c in communities])
    # Spread the map to roughly the islands' total area, then remove overlaps.
    spread = np.sqrt((radii**2).sum()) * MAP_SPREAD
    centres = separate_circles(meta_xy * spread, radii)

    # 2. Core nodes of each island.
    positions: Positions = {}
    spacing: dict[int, float] = {}
    core_by_c = core_pairs.assign(
        CA=core_pairs["A"].map(community), CB=core_pairs["B"].map(community)
    )
    core_by_c = core_by_c[core_by_c["CA"] == core_by_c["CB"]]
    for c in communities:
        core = [n for n in members[c] if n not in leaf_parent]
        i_c = index_c[c]
        radius = radii[i_c]
        spacing[c] = radius / np.sqrt(len(members[c]))
        if not core:
            continue
        local = {n: i for i, n in enumerate(core)}
        inner = core_by_c[core_by_c["CA"] == c]
        xy = _fr_layout(
            len(core),
            [(local[a], local[b]) for a, b in zip(inner["A"], inner["B"], strict=True)],
            np.log1p(inner["Weight"]).tolist(),
            rng,
        )
        # Cores fill 80% of the radius; leaf rings use the rest.
        xy = centres[i_c] + xy * radius * 0.8
        positions.update({n: (float(x), float(y)) for n, (x, y) in zip(core, xy, strict=True)})

    # 3. Leaves on rings around their only neighbour, starting from the side facing away
    #    from the island centre so they fan outwards.
    leaves_of: dict[str, list[str]] = defaultdict(list)
    for leaf, parent in leaf_parent.items():
        leaves_of[parent].append(leaf)
    for parent in sorted(leaves_of):
        leaves = sorted(leaves_of[parent])
        px, py = positions[parent]
        c = community[parent]
        cx, cy = centres[index_c[c]]
        s = spacing[c]
        ring = max(s * 0.6, len(leaves) * s * LEAF_RING_GAP / (2 * np.pi))
        start = np.arctan2(py - cy, px - cx) if (px, py) != (cx, cy) else 0.0
        angles = (
            start + np.linspace(-np.pi, np.pi, len(leaves), endpoint=False) + np.pi / len(leaves)
        )
        for leaf, a in zip(leaves, angles, strict=True):
            positions[leaf] = (float(px + ring * np.cos(a)), float(py + ring * np.sin(a)))

    return positions
