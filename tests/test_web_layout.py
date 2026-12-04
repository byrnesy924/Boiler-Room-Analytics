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
    nodes = pd.DataFrame({"Node": list(community), "Community": list(community.values())})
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


# --- Stability across data refreshes ---------------------------------------------------------


def test_match_communities_by_overlap_one_to_one():
    previous = {10: {"a", "b", "c", "d"}, 11: {"e", "f", "g"}}
    current = {
        0: {"a", "b", "c", "x"},  # 3/5 with island 10
        1: {"e", "f", "g", "h"},  # 3/4 with island 11
        2: {"a", "q"},  # 1/5 with island 10: below threshold, and 10 is taken anyway
    }
    assert wl.match_communities(current, previous) == {0: 10, 1: 11}
    assert wl.match_communities(current, previous, min_jaccard=0.7) == {1: 11}


def test_state_round_trips_through_json(islands):
    pytest.importorskip("igraph")
    edges, nodes = islands
    _, state = wl.community_layout_with_state(edges, nodes, seed=42)
    restored = wl.LayoutState.from_json(state.to_json())
    assert restored.islands.keys() == state.islands.keys()
    assert restored.nodes.keys() == state.nodes.keys()
    with pytest.raises(ValueError):
        wl.LayoutState.from_json({**state.to_json(), "version": 99})


def test_unchanged_input_with_state_gives_the_same_layout(islands):
    pytest.importorskip("igraph")
    edges, nodes = islands
    first, state = wl.community_layout_with_state(edges, nodes, seed=42)
    again, _ = wl.community_layout_with_state(edges, nodes, seed=42, previous=state)
    for node, (x, y) in first.items():
        assert again[node] == pytest.approx((x, y), abs=1e-3)  # state is rounded to 5 dp


def _grown(islands):
    """The islands fixture plus a new core node K in community 0 and a new community 3."""
    edges, nodes = islands
    extra = [("K", "A", "collab", 2), ("K", "B", "collab", 2)]
    extra += [(s, t, "collab", 3) for s, t in [("X", "Y"), ("Y", "Z"), ("X", "Z")]]
    extra.append(("X", "F", "played", 1))
    edges = pd.concat([edges, _edges(extra)], ignore_index=True)
    more = pd.DataFrame({"Node": ["K", "X", "Y", "Z"], "Community": [0, 3, 3, 3]})
    return edges, pd.concat([nodes, more], ignore_index=True)


def test_growth_keeps_islands_and_known_nodes_in_place(islands):
    pytest.importorskip("igraph")
    edges, nodes = islands
    _, before = wl.community_layout_with_state(edges, nodes, seed=42)
    grown_edges, grown_nodes = _grown(islands)
    after_pos, after = wl.community_layout_with_state(
        grown_edges, grown_nodes, seed=42, previous=before
    )

    # Every previous island is kept under the same key; the new community gets a new key.
    assert before.islands.keys() <= after.islands.keys()
    assert len(after.islands) == len(before.islands) + 1
    assert after.next_key == before.next_key + 1
    # Known core nodes keep their island-local positions exactly.
    for node, (u, v, key) in before.nodes.items():
        assert after.nodes[node] == pytest.approx((u, v, key))
    # The new core node sits inside its island, next to its neighbours.
    assert after.nodes["K"][2] == before.nodes["A"][2]
    assert np.hypot(*after.nodes["K"][:2]) <= 1 + 1e-9
    assert set(after_pos) == set(grown_nodes["Node"])


def test_without_state_growth_is_laid_out_fresh(islands):
    pytest.importorskip("igraph")
    grown_edges, grown_nodes = _grown(islands)
    fresh = wl.community_layout(grown_edges, grown_nodes, seed=42)
    explicit, _ = wl.community_layout_with_state(grown_edges, grown_nodes, seed=42, previous=None)
    assert fresh == explicit
