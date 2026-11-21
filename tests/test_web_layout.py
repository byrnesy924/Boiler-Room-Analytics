import numpy as np
import pandas as pd
import pytest

from src import web_layout as wl


def _edges(rows):
    return pd.DataFrame(rows, columns=["Source", "Target", "EdgeType", "Weight"])


@pytest.fixture
def islands():
    """Two 5-cliques (communities 0 and 1) joined by one edge; hub A has 6 leaves, and an
    isolated pair (P, Q) where neither end counts as a leaf."""
    rows = []
    for clique in (list("ABCDE"), list("FGHIJ")):
        rows += [(s, t, "collab", 3) for i, s in enumerate(clique) for t in clique[i + 1 :]]
    rows.append(("E", "F", "played", 1))
    rows += [("A", f"leaf{i}", "played", 1) for i in range(6)]
    rows.append(("P", "Q", "collab", 1))
    edges = _edges(rows)
    community = {**dict.fromkeys("ABCDE", 0), **dict.fromkeys("FGHIJ", 1), "P": 2, "Q": 2}
    community.update({f"leaf{i}": 0 for i in range(6)})
    nodes = pd.DataFrame({"Node": list(community), "LouvainCommunity": list(community.values())})
    return edges, nodes


def test_split_leaves():
    pairs = wl.undirected_weights(
        _edges([("A", "B", "played", 1), ("A", "C", "played", 1), ("P", "Q", "collab", 1)])
    )
    assert wl.split_leaves(pairs) == {"B": "A", "C": "A"}


def test_layout_places_every_node_deterministically(islands):
    pytest.importorskip("igraph")
    edges, nodes = islands
    pos = wl.community_layout(edges, nodes, seed=42)
    assert set(pos) == set(nodes["Node"])
    assert all(np.isfinite(v).all() for v in pos.values())
    assert pos == wl.community_layout(edges, nodes, seed=42)


def test_leaves_ring_their_parent(islands):
    pytest.importorskip("igraph")
    edges, nodes = islands
    pos = wl.community_layout(edges, nodes, seed=42)
    a = np.array(pos["A"])
    dists = [np.linalg.norm(np.array(pos[f"leaf{i}"]) - a) for i in range(6)]
    assert max(dists) - min(dists) < 1e-9  # all on one ring
    angles = sorted(np.arctan2(*(np.array(pos[f"leaf{i}"]) - a)[::-1]) for i in range(6))
    assert min(np.diff(angles)) > 0.5  # spread out, not stacked


def test_islands_do_not_overlap():
    centres = np.array([[0.0, 0.0], [0.1, 0.0], [0.0, 0.2]])
    radii = np.array([2.0, 1.0, 1.0])
    xy = wl.separate_circles(centres, radii)
    for i in range(3):
        for j in range(i + 1, 3):
            assert np.linalg.norm(xy[i] - xy[j]) >= radii[i] + radii[j]
