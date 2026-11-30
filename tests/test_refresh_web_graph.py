"""The orchestrator only sequences steps: check the order, the flags passed on, and that it
stops at the first failure. Each step has its own tests."""

import pytest

from src import refresh_web_graph as refresh


@pytest.fixture
def calls(monkeypatch):
    """Replace every step with a recorder; ``outcomes`` lets a test make a step fail."""
    log: list[tuple] = []
    outcomes = {"clean": True, "pull-state": 0, "export": 0, "publish": 0}

    monkeypatch.setattr(
        refresh, "clean_step", lambda src: log.append(("clean",)) or outcomes["clean"]
    )
    monkeypatch.setattr(
        refresh.export_web_graph,
        "main",
        lambda argv: log.append(("export", *argv)) or outcomes["export"],
    )
    monkeypatch.setattr(
        refresh.publish_graph,
        "main",
        lambda argv: log.append((argv[-1], argv[1])) or outcomes[argv[-1]],
    )
    return log, outcomes


def test_runs_every_step_in_order(calls):
    log, _ = calls
    assert refresh.main([]) == 0
    assert log == [("clean",), ("export",), ("publish", "local")]


def test_s3_pulls_state_before_exporting(calls):
    log, _ = calls
    assert refresh.main(["--target", "s3", "--skip-clean", "--fresh-communities"]) == 0
    assert log == [("pull-state", "s3"), ("export", "--fresh-communities"), ("publish", "s3")]


@pytest.mark.parametrize(
    ("failing", "outcome", "expected_log"),
    [
        ("clean", False, [("clean",)]),
        ("export", 1, [("clean",), ("export",)]),
        ("publish", 1, [("clean",), ("export",), ("publish", "local")]),
    ],
)
def test_stops_at_the_first_failure(calls, failing, outcome, expected_log):
    log, outcomes = calls
    outcomes[failing] = outcome
    assert refresh.main([]) == 1
    assert log == expected_log


def test_no_publish(calls):
    log, _ = calls
    assert refresh.main(["--skip-clean", "--no-publish"]) == 0
    assert log == [("export",)]
