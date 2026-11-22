import pandas as pd
import pytest

from src import web_communities as wc
from src.web_layout import LayoutState


def _graph(pairs):
    edges = pd.DataFrame(
        [{"Source": a, "Target": b, "EdgeType": "played", "Weight": w} for a, b, w in pairs]
    )
    names = sorted(set(edges["Source"]) | set(edges["Target"]))
    return edges, pd.DataFrame({"Node": names})


def _clique(names, weight=3):
    return [(a, b, weight) for i, a in enumerate(names) for b in names[i + 1 :]]


@pytest.fixture
def two_cliques():
    """A big and a small clique joined by one weak edge."""
    return _graph(_clique(list("ABCDE")) + _clique(list("XYZ")) + [("E", "X", 1)])


def test_finds_cliques_numbered_by_size(two_cliques):
    community = wc.leiden_communities(*two_cliques)
    assert set(community) == set("ABCDEXYZ")
    assert {community[n] for n in "ABCDE"} == {0}
    assert {community[n] for n in "XYZ"} == {1}


def test_is_reproducible(two_cliques):
    assert wc.leiden_communities(*two_cliques) == wc.leiden_communities(*two_cliques)


def test_warm_start_keeps_a_valid_previous_split_and_places_new_nodes(two_cliques):
    edges, _ = two_cliques
    grown_edges, grown_nodes = _graph(
        list(edges[["Source", "Target", "Weight"]].itertuples(index=False, name=None))
        + [("Z", "NEW", 2)]
    )
    initial = {**dict.fromkeys("ABCDE", 7), **dict.fromkeys("XYZ", 3)}  # arbitrary stable keys
    community = wc.leiden_communities(grown_edges, grown_nodes, initial=initial)
    assert len({community[n] for n in "ABCDE"}) == 1
    assert community["NEW"] == community["X"] != community["A"]


def test_initial_membership_reads_island_keys():
    state = LayoutState(nodes={"A": (0.1, 0.2, 5), "B": (0.0, 0.0, 9)}, next_key=10)
    assert wc.initial_membership(state) == {"A": 5, "B": 9}
    assert wc.initial_membership(None) == {}


def test_result_is_a_fixed_point_of_a_warm_start(two_cliques):
    community = wc.leiden_communities(*two_cliques)
    assert wc.leiden_communities(*two_cliques, initial=community) == community


def test_initial_membership_prefers_full_membership():
    state = LayoutState(nodes={"A": (0.0, 0.0, 5)}, membership={"A": 5, "leaf": 5})
    assert wc.initial_membership(state) == {"A": 5, "leaf": 5}
