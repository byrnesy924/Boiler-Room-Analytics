import copy
import json
from pathlib import Path

import pytest

from src import graph_contract as gc

SAMPLE = Path(__file__).parents[1] / "docs" / "contract" / "graph.v1.sample.json"


@pytest.fixture
def payload():
    return json.loads(SAMPLE.read_text(encoding="utf-8"))


def to_bytes(payload) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def problems_of(payload) -> str:
    with pytest.raises(gc.ContractError) as err:
        gc.load_graph(to_bytes(payload))
    return str(err.value)


def test_the_golden_sample_is_valid(payload):
    assert gc.load_graph(SAMPLE.read_bytes()) == payload
    assert gc.find_problems(payload) == []


def test_edited_content_no_longer_matches_its_version(payload):
    payload["edges"][0]["weight"] += 1  # e.g. someone hand-edited the file
    assert "doesn't match the content" in problems_of(payload)


def test_regenerated_version_makes_an_edited_file_valid_again(payload):
    payload["edges"][0]["weight"] += 1
    payload["graphVersion"] = f"20260101T000000Z-{gc.content_hash(payload)[:8]}"
    assert gc.find_problems(payload) == []


def test_duplicate_and_empty_ids(payload):
    dup = copy.deepcopy(payload)
    dup["nodes"][1]["id"] = dup["nodes"][0]["id"]
    assert "duplicate node ids" in problems_of(dup)

    empty = copy.deepcopy(payload)
    empty["nodes"][0]["id"] = ""
    assert "non-empty string id" in problems_of(empty)


def test_edges_must_point_at_nodes(payload):
    payload["edges"][0]["target"] = "Nobody"
    assert "missing nodes: ['Nobody']" in problems_of(payload)


def test_stats_must_match(payload):
    payload["stats"]["nodes"] += 1
    assert "stats say" in problems_of(payload)


@pytest.mark.parametrize("version", [None, 2, "1"])
def test_unknown_schema_version(payload, version):
    payload["schemaVersion"] = version
    assert "unknown schemaVersion" in problems_of(payload)


@pytest.mark.parametrize("gv", [None, "2026-01-01T00:00:00Z-abcdef12", "20260101T000000Z-XYZ"])
def test_graph_version_format(payload, gv):
    payload["graphVersion"] = gv
    assert "not <YYYYMMDDTHHMMSSZ>-<8 hex>" in problems_of(payload)


def test_not_json_or_not_an_object():
    with pytest.raises(gc.ContractError, match="not valid UTF-8 JSON"):
        gc.load_graph(b"{not json")
    with pytest.raises(gc.ContractError, match="not a JSON object"):
        gc.load_graph(b"[1, 2]")


def test_every_problem_is_reported_at_once(payload):
    payload["edges"][0]["target"] = "Nobody"
    payload["stats"]["edges"] += 1
    with pytest.raises(gc.ContractError) as err:
        gc.load_graph(to_bytes(payload))
    assert len(err.value.problems) == 3  # missing node, stats, and the content no longer matches


def test_sha8():
    assert gc.sha8("20261123T100000Z-3fa91c2e") == "3fa91c2e"
