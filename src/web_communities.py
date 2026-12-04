"""Communities for the web graph: seeded Leiden, warm-started from the previous export.

Louvain (``src/network_analytics.py``) rebuilds communities from scratch on every run. The
communities here are weak (modularity ~0.77), so adding 3% more sets moved 37% of artists to
a different community, and each move drags an artist to a different island on the map. Warm-started
Leiden begins from last run's membership and only changes what the new data justifies (11% churn
in the same experiment, with slightly higher modularity). See docs/front_end_design.md, 3.3.

Warm starts let communities drift slowly away from what a fresh run would find. The exporter's
``--fresh-communities`` flag recomputes them from scratch (the layout still warm-starts, so the
map moves as little as possible). Do this every few months; see docs/backend_deisgn.md.

The legacy Graphistry pipeline keeps Louvain; the two no longer give identical communities.
"""

import random
from collections import Counter
from collections.abc import Mapping

import pandas as pd

from src.config import SEED
from src.web_layout import LayoutState, undirected_weights

MAX_PASSES = 10  # warm passes until the partition stops changing (it took 2-3 in practice)


def initial_membership(state: LayoutState | None) -> dict[str, int]:
    """Previous community (stable island key) of every artist in ``state``. A version-1 state
    only knows core artists; their leaves then start alone and join their neighbour."""
    if state is None:
        return {}
    if state.membership:
        return dict(state.membership)
    return {node: key for node, (_u, _v, key) in state.nodes.items()}


def leiden_communities(
    edges: pd.DataFrame,
    nodes: pd.DataFrame,
    seed: int = SEED,
    initial: Mapping[str, int] | None = None,
) -> dict[str, int]:
    """Community of every node in ``nodes`` (column Node), numbered by size (0 = largest,
    ties by first member name), like ``network_analytics.assign_communities``.

    Weighted modularity on the undirected graph (weights summed across edge types and
    directions). ``initial`` maps known nodes to their previous community; any other node
    starts alone. Seeded, so the same input always gives the same communities.

    One Leiden run does not always reproduce its own starting partition, so warm runs on
    unchanged data would keep flipping a few boundary artists. Passes are repeated from the
    previous result until it is a fixed point, so a rerun on unchanged data is identical.
    """
    import igraph as ig  # imported here: only the web export needs it

    names: list[str] = nodes["Node"].tolist()
    index = {n: i for i, n in enumerate(names)}
    pairs = undirected_weights(edges)
    graph = ig.Graph(
        n=len(names), edges=list(zip(pairs["A"].map(index), pairs["B"].map(index), strict=True))
    )

    weights = pairs["Weight"].astype(float).tolist()

    def run(start: Mapping[str, int] | None) -> dict[str, int]:
        membership = None
        if start:
            # Leiden wants labels 0..k-1: compact previous labels, new nodes get fresh ones.
            compact: dict[tuple, int] = {}
            membership = [
                compact.setdefault(("old", start[n]) if n in start else ("new", n), len(compact))
                for n in names
            ]
        ig.set_random_number_generator(random.Random(seed))
        partition = graph.community_leiden(
            objective_function="modularity",
            weights=weights,
            n_iterations=-1,  # until stable
            initial_membership=membership,
        )
        return _ranked(names, partition.membership)

    result = run(initial)
    for _ in range(MAX_PASSES):
        again = run(result)
        if again == result:  # ranked numbering makes equal partitions equal dicts
            break
        result = again
    return result


def _ranked(names: list[str], membership: list[int]) -> dict[str, int]:
    """Renumber communities by size (0 = largest), ties by their first member's name."""
    sizes = Counter(membership)
    first: dict[int, str] = {}
    for n, c in zip(names, membership, strict=True):
        first[c] = min(first.get(c, n), n)
    rank = {c: i for i, c in enumerate(sorted(sizes, key=lambda c: (-sizes[c], first[c])))}
    return {n: rank[c] for n, c in zip(names, membership, strict=True)}
