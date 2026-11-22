"""Community-islands layout for the web graph (docs/front_end_design.md, stage 3).

Built to stay fast and readable as the graph grows (~10x today's 10k nodes):

1. **Community map.** Collapse each community to one node (edge weight = total weight
   between communities) and lay that small graph out, so related communities sit together.
2. **Islands.** Lay out each community's *core* (non-leaf) nodes on their own, scaled into a
   circle whose area is proportional to the community's size. Many small layouts instead of
   one huge one: cost grows roughly linearly with the number of communities.
3. **Leaves.** Nodes with a single neighbour (about a third of all nodes) are not laid out by
   force; they are placed on a ring around that neighbour, so they never bury hubs.
4. **Separation.** Island circles are pushed apart until none overlap.

Everything is seeded (``SEED``), so the same input always gives the same picture.

**Stability across data refreshes.** Community detection renumbers and reshapes communities
when the data changes, and a fresh layout would reshuffle the whole map. Given the previous run's
``LayoutState``, communities are matched to previous islands by member overlap (Jaccard), and
matched islands keep their place on the map and their nodes' positions within the island; only
new islands and new nodes are placed (next to what they link to). Unchanged input gives an
identical layout. Pass ``previous=None`` (``--relayout`` in the exporter) for a fresh layout.
"""

import random
from collections import defaultdict
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from src.config import SEED

Positions = dict[str, tuple[float, float]]

ISLAND_GAP = 0.45  # empty space between islands, as a fraction of the smaller radius
LEAF_RING_GAP = 0.35  # arc length between neighbouring leaves on a ring, in node spacings
GRAVITY = 0.05  # pull of each node towards its island centre, relative to the median edge
PACKING_PULL = 0.02  # per-iteration pull of islands towards the map centre while packing
MIN_MATCH_JACCARD = 0.3  # member overlap needed to treat a community as a previous island
MIN_KNOWN_SHARE = 0.5  # share of an island's core already placed before it is kept as is
NEW_NODE_JITTER = 0.05  # spread of new nodes around their placed neighbours (radius = 1)
CORE_FILL = 0.8  # share of an island's radius used by its core nodes (leaf rings use the rest)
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
    outside = dist > 1 + 1e-4  # tolerance: saved state is rounded, rim nodes sit at exactly 1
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


@dataclass
class LayoutState:
    """What a run needs to remember so the next run can keep the map stable.

    Island keys are stable across runs (unlike community numbers). Positions are in
    layout units: island centres on the map, and core nodes in island-local coordinates (unit
    circle), so islands can grow or shrink without moving their members around. Leaf
    positions are not stored: they are placed by rule around their neighbour. ``membership``
    holds every node's island key (leaves too): the next run's community detection starts
    from it (``src/web_communities.py``).
    """

    islands: dict[int, tuple[float, float, float]] = field(default_factory=dict)  # x, y, radius
    nodes: dict[str, tuple[float, float, int]] = field(default_factory=dict)  # u, v, island key
    next_key: int = 0
    membership: dict[str, int] = field(default_factory=dict)  # node -> island key (all nodes)

    def absolute(self, node: str) -> np.ndarray:
        """A stored core node's position on the map (layout units)."""
        u, v, key = self.nodes[node]
        x, y, radius = self.islands[key]
        return np.array([x, y]) + np.array([u, v]) * radius * CORE_FILL

    def to_json(self) -> dict:
        return {
            "version": 2,
            "next_key": self.next_key,
            "islands": {
                str(k): [round(x, 4), round(y, 4), round(r, 4)]
                for k, (x, y, r) in self.islands.items()
            },
            "nodes": {n: [round(u, 5), round(v, 5), k] for n, (u, v, k) in self.nodes.items()},
            "membership": self.membership,
        }

    @classmethod
    def from_json(cls, data: dict) -> "LayoutState":
        if data.get("version") not in (1, 2):  # version 1 had no membership
            raise ValueError(f"Unsupported layout state version: {data.get('version')}")
        return cls(
            islands={
                int(k): (float(x), float(y), float(r)) for k, (x, y, r) in data["islands"].items()
            },
            nodes={n: (float(u), float(v), int(k)) for n, (u, v, k) in data["nodes"].items()},
            next_key=int(data["next_key"]),
            membership={n: int(k) for n, k in data.get("membership", {}).items()},
        )


def match_communities(
    current: dict[int, set[str]],
    previous: dict[int, set[str]],
    min_jaccard: float = MIN_MATCH_JACCARD,
) -> dict[int, int]:
    """One-to-one match of current communities to previous island keys by Jaccard overlap of
    members, best overlaps first. Pairs below ``min_jaccard`` stay unmatched."""
    owner = {n: k for k, members in previous.items() for n in members}
    overlap: dict[tuple[int, int], int] = defaultdict(int)
    for c, members in current.items():
        for n in members:
            if n in owner:
                overlap[(c, owner[n])] += 1
    scored = []
    for (c, k), shared in overlap.items():
        jaccard = shared / (len(current[c]) + len(previous[k]) - shared)
        if jaccard >= min_jaccard:
            scored.append((-jaccard, c, k))
    matched: dict[int, int] = {}
    used: set[int] = set()
    for _, c, k in sorted(scored):
        if c not in matched and k not in used:
            matched[c] = k
            used.add(k)
    return matched


def _place_new_islands(
    keys: list[int],
    centres: dict[int, np.ndarray],
    meta: pd.DataFrame,
    rng: np.random.Generator,
) -> None:
    """Put islands without a previous position next to the islands they link to most
    (weighted mean of their centres), or at the edge of the map if they link to none.
    ``meta`` has columns KA, KB (island keys) and Weight."""
    if centres:
        known = np.array(list(centres.values()))
        middle = known.mean(axis=0)
        reach = float(np.linalg.norm(known - middle, axis=1).max())
    else:
        middle, reach = np.zeros(2), 1.0
    for k in keys:
        links = meta[(meta["KA"] == k) | (meta["KB"] == k)]
        others = [
            (b if a == k else a, w)
            for a, b, w in zip(links["KA"], links["KB"], links["Weight"], strict=True)
        ]
        others = [(o, w) for o, w in others if o in centres]
        if others:
            weights = np.array([w for _, w in others], dtype=float)
            point = np.average([centres[o] for o, _ in others], axis=0, weights=weights)
        else:
            angle = rng.uniform(0, 2 * np.pi)
            point = middle + (reach + 1.0) * np.array([np.cos(angle), np.sin(angle)])
        centres[k] = point + rng.normal(0, 0.5, size=2)  # so stacked newcomers can separate


def _extend_island(
    core: list[str],
    known: dict[str, tuple[float, float]],
    inner: pd.DataFrame,
    rng: np.random.Generator,
) -> np.ndarray:
    """Island-local positions that keep every known node where it was. New nodes go to the mean
    of their already-placed neighbours (plus a little jitter), or anywhere inside the island if
    they have none. Processed in rounds so chains of new nodes still find a neighbour."""
    placed = {n: np.array(xy, dtype=float) for n, xy in known.items()}
    neighbours: dict[str, list[str]] = defaultdict(list)
    for a, b in zip(inner["A"], inner["B"], strict=True):
        neighbours[a].append(b)
        neighbours[b].append(a)
    pending = [n for n in core if n not in placed]
    while pending:
        progressed = False
        for n in pending:
            linked = [placed[m] for m in neighbours[n] if m in placed]
            if linked:
                placed[n] = np.mean(linked, axis=0) + rng.normal(0, NEW_NODE_JITTER, size=2)
                progressed = True
        if not progressed:  # the rest link to nothing placed: scatter inside the island
            for n in pending:
                angle, r = rng.uniform(0, 2 * np.pi), 0.9 * np.sqrt(rng.uniform())
                placed[n] = np.array([r * np.cos(angle), r * np.sin(angle)])
        pending = [n for n in pending if n not in placed]
    unit = np.array([placed[n] for n in core])
    # Keep everything inside the island circle.
    dist = np.linalg.norm(unit, axis=1)
    outside = dist > 1 + 1e-4  # tolerance: saved state is rounded, rim nodes sit at exactly 1
    unit[outside] /= dist[outside, None]
    return unit


def community_layout_with_state(
    edges: pd.DataFrame,
    nodes: pd.DataFrame,
    seed: int = SEED,
    previous: LayoutState | None = None,
) -> tuple[Positions, LayoutState]:
    """Positions for every node in ``nodes`` (columns Node, Community), plus the state
    for the next run. With ``previous``, matched islands and known nodes keep their places."""
    rng = random.Random(seed)
    nrng = np.random.default_rng(seed)
    pairs = undirected_weights(edges)
    community = dict(zip(nodes["Node"], nodes["Community"], strict=True))
    leaf_parent = split_leaves(pairs)
    core_pairs = pairs[~pairs["A"].isin(leaf_parent) & ~pairs["B"].isin(leaf_parent)]

    members: dict[int, list[str]] = defaultdict(list)
    for node in nodes["Node"]:  # node order is deterministic (sorted by the exporter)
        members[community[node]].append(node)
    communities = sorted(members)
    core_of = {c: [n for n in members[c] if n not in leaf_parent] for c in communities}

    # Stable island keys: matched communities inherit the previous key, others get new ones.
    prev_islands = previous.islands if previous is not None else {}
    prev_nodes = previous.nodes if previous is not None else {}
    previous_cores: dict[int, set[str]] = defaultdict(set)
    for n, (_u, _v, k) in prev_nodes.items():
        previous_cores[k].add(n)
    matched = match_communities({c: set(core_of[c]) for c in communities}, previous_cores)
    next_key = previous.next_key if previous is not None else 0
    key_of: dict[int, int] = {}
    for c in communities:
        if c in matched and matched[c] in prev_islands:
            key_of[c] = matched[c]
        else:
            key_of[c] = next_key
            next_key += 1

    # 1. Community map, weighted by edges between communities.
    index_c = {c: i for i, c in enumerate(communities)}
    cross = pairs.assign(CA=pairs["A"].map(community), CB=pairs["B"].map(community))
    cross = cross[cross["CA"] != cross["CB"]]
    lo, hi = cross[["CA", "CB"]].min(axis=1), cross[["CA", "CB"]].max(axis=1)
    meta = cross.assign(CA=lo, CB=hi).groupby(["CA", "CB"], as_index=False)["Weight"].sum()
    # Island radius: area proportional to member count (leaves included).
    radii = np.array([np.sqrt(len(members[c])) for c in communities])

    # Previous map positions of each community's core members that were already laid out.
    # Community detection often re-forms communities from existing artists (Louvain matched only
    # 50 of 70 islands after adding 3% more data), so an unmatched island made of known artists
    # is put back where those artists were, not treated as new.
    known_abs = {
        c: [previous.absolute(n) for n in core_of[c] if n in prev_nodes]
        for c in communities
        if previous is not None
    }
    kept = [c for c in communities if key_of[c] in prev_islands]
    reformed = [
        c
        for c in communities
        if c not in kept
        and known_abs.get(c)
        and len(known_abs[c]) >= MIN_KNOWN_SHARE * max(1, len(core_of[c]))
    ]
    if previous is not None and (kept or reformed):
        # Warm start: kept islands stay where they were, re-formed ones go where their members
        # were, new ones go next to the islands they link to; then overlaps are only pushed
        # apart (no pull to the centre, which would move everything).
        centre_by_key = {key_of[c]: np.array(prev_islands[key_of[c]][:2]) for c in kept}
        for c in reformed:
            centre_by_key[key_of[c]] = np.median(np.array(known_abs[c]), axis=0)
        meta_keys = meta.assign(KA=meta["CA"].map(key_of), KB=meta["CB"].map(key_of))
        new_keys = [key_of[c] for c in communities if key_of[c] not in centre_by_key]
        _place_new_islands(new_keys, centre_by_key, meta_keys, nrng)
        start = np.array([centre_by_key[key_of[c]] for c in communities])
        centres = separate_circles(start, radii, packing_iterations=0)
    else:
        meta_xy = _fr_layout(
            len(communities),
            [(index_c[a], index_c[b]) for a, b in zip(meta["CA"], meta["CB"], strict=True)],
            np.log1p(meta["Weight"]).tolist(),
            rng,
        )
        # Spread the map to roughly the islands' total area, then pack without overlaps.
        spread = np.sqrt((radii**2).sum()) * MAP_SPREAD
        centres = separate_circles(meta_xy * spread, radii)

    # 2. Core nodes of each island, in island-local unit coordinates.
    positions: Positions = {}
    spacing: dict[int, float] = {}
    state = LayoutState(
        next_key=next_key, membership={n: key_of[community[n]] for n in nodes["Node"]}
    )
    core_by_c = core_pairs.assign(
        CA=core_pairs["A"].map(community), CB=core_pairs["B"].map(community)
    )
    core_by_c = core_by_c[core_by_c["CA"] == core_by_c["CB"]]
    for c in communities:
        core = core_of[c]
        i_c = index_c[c]
        key = key_of[c]
        radius = radii[i_c]
        spacing[c] = radius / np.sqrt(len(members[c]))
        state.islands[key] = (float(centres[i_c][0]), float(centres[i_c][1]), float(radius))
        if not core:
            continue
        local = {n: i for i, n in enumerate(core)}
        inner = core_by_c[core_by_c["CA"] == c]
        if c in kept:
            # Same island as before: members keep their island-local position exactly
            # (members that moved here from another island are placed by their neighbours).
            known = {
                n: prev_nodes[n][:2] for n in core if n in prev_nodes and prev_nodes[n][2] == key
            }
        elif previous is not None and c in reformed:
            # Re-formed island: members keep their previous map position, expressed relative
            # to the new island (clipped into it by _extend_island).
            known = {
                n: tuple((previous.absolute(n) - centres[i_c]) / (radius * CORE_FILL))
                for n in core
                if n in prev_nodes
            }
        else:
            known = {}
        if known and len(known) >= MIN_KNOWN_SHARE * len(core):
            unit = _extend_island(core, known, inner, nrng)
        else:
            unit = _fr_layout(
                len(core),
                [(local[a], local[b]) for a, b in zip(inner["A"], inner["B"], strict=True)],
                np.log1p(inner["Weight"]).tolist(),
                rng,
            )
        state.nodes.update(
            {n: (float(u), float(v), key) for n, (u, v) in zip(core, unit, strict=True)}
        )
        # Cores fill CORE_FILL of the radius; leaf rings use the rest.
        xy = centres[i_c] + unit * radius * CORE_FILL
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
        start_angle = np.arctan2(py - cy, px - cx) if (px, py) != (cx, cy) else 0.0
        angles = (
            start_angle
            + np.linspace(-np.pi, np.pi, len(leaves), endpoint=False)
            + np.pi / len(leaves)
        )
        for leaf, a in zip(leaves, angles, strict=True):
            positions[leaf] = (float(px + ring * np.cos(a)), float(py + ring * np.sin(a)))

    return positions, state


def community_layout(
    edges: pd.DataFrame,
    nodes: pd.DataFrame,
    seed: int = SEED,
    previous: LayoutState | None = None,
) -> Positions:
    """Positions only (see ``community_layout_with_state``)."""
    return community_layout_with_state(edges, nodes, seed, previous)[0]


class StableCommunityLayout:
    """A ``Layout`` for the exporter that warm-starts from ``previous`` and keeps the new
    state on ``self.state`` after it is called."""

    def __init__(self, previous: LayoutState | None = None, seed: int = SEED) -> None:
        self.previous = previous
        self.seed = seed
        self.state: LayoutState | None = None

    def __call__(self, edges: pd.DataFrame, nodes: pd.DataFrame) -> Positions:
        positions, self.state = community_layout_with_state(edges, nodes, self.seed, self.previous)
        return positions
