import json
from datetime import UTC, datetime

import numpy as np
import pandas as pd
import pytest

from src import export_web_graph as ewg


def _row(**names):
    return {"TrackName": "T", "Genre": np.nan, "Date": "2020", "DJ": "x", "Artist": "y", **names}


@pytest.fixture
def df():
    return pd.DataFrame(
        [
            _row(DJ0="Ben UFO", Artist0="Joy Orbison"),
            _row(DJ0="Ben UFO", Artist0="Joy Orbison"),
            _row(DJ0="Ben UFO", Artist0="Pearson Sound", Artist1="Ramadanman"),
            _row(DJ0="Skream", DJ1="Benga", Artist0="Mala", RemixOrEdit0="Coki"),
            _row(DJ0="Björk", Artist0="Arca"),
        ]
    )


def fake_layout(edges, nodes):
    """Deterministic stand-in for the real layout: nodes on a line."""
    return {node: (float(i), float(-i)) for i, node in enumerate(nodes["Node"])}


@pytest.fixture
def payload(df):
    return ewg.build_web_graph(
        df, layout=fake_layout, generated_at=datetime(2026, 1, 1, tzinfo=UTC)
    )


def test_header_and_stats(payload):
    assert payload["schemaVersion"] == ewg.SCHEMA_VERSION
    assert payload["generatedAt"] == "2026-01-01T00:00:00Z"
    assert payload["stats"]["nodes"] == len(payload["nodes"])
    assert payload["stats"]["edges"] == len(payload["edges"])
    assert payload["stats"]["communities"] == len({n["community"] for n in payload["nodes"]})


def test_edges_reference_nodes_and_follow_conventions(payload):
    ids = [n["id"] for n in payload["nodes"]]
    assert len(ids) == len(set(ids))
    for e in payload["edges"]:
        assert {e["source"], e["target"]} <= set(ids)
        assert e["type"] in ewg.EDGE_TYPES
        assert isinstance(e["weight"], int) and e["weight"] >= 1
        if e["type"] in ("collab", "b2b"):
            assert e["source"] < e["target"]


def test_weights_and_degree(payload):
    played = {(e["source"], e["target"]): e["weight"] for e in payload["edges"]}
    assert played[("Ben UFO", "Joy Orbison")] == 2
    nodes = {n["id"]: n for n in payload["nodes"]}
    assert nodes["Ben UFO"]["degree"] == 4  # 2 Joy Orbison + 1 Pearson Sound + 1 Ramadanman
    assert payload["nodes"][0]["id"] == "Ben UFO"  # sorted by degree, highest first
    degrees = [n["degree"] for n in payload["nodes"]]
    assert degrees == sorted(degrees, reverse=True)


def test_positions_scaled_into_bounds(payload):
    xy = np.array([(n["x"], n["y"]) for n in payload["nodes"]])
    assert np.abs(xy).max() == pytest.approx(ewg.COORD_BOUND)
    assert (xy.min(axis=0) + xy.max(axis=0)) / 2 == pytest.approx([0, 0])


def test_scale_positions_handles_empty_and_single_node():
    assert ewg.scale_positions({}) == ({}, 1.0)
    assert ewg.scale_positions({"A": (5.0, 5.0)}) == ({"A": (0.0, 0.0)}, 1.0)
    positions, factor = ewg.scale_positions({"A": (0.0, 0.0), "B": (4.0, 0.0)})
    assert factor == ewg.COORD_BOUND / 2 and positions["B"] == (ewg.COORD_BOUND, 0.0)


def test_write_is_compact_utf8(payload, tmp_path):
    out = tmp_path / "web" / "graph.v1.json"
    ewg.write_web_graph(payload, out)
    text = out.read_text(encoding="utf-8")
    assert "Björk" in text and ", " not in text
    assert json.loads(text) == payload


def test_igraph_layout_is_seeded(df):
    pytest.importorskip("igraph")
    edges, nodes = ewg.create_edglist(df)
    first = ewg.igraph_layout(edges, nodes, seed=42)
    assert first == ewg.igraph_layout(edges, nodes, seed=42)
    assert set(first) == set(nodes["Node"])
