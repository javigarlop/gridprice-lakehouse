"""The twin's declared OpenLineage events (ADR 0018), without Marquez."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from gridprice import lineage

NOW = datetime(2026, 12, 9, 11, 0, tzinfo=UTC)
INPUTS = {
    "bronze.readings": ["landing:readings"],
    "silver.readings": ["bronze.readings", "bronze.meters"],
}


def _events() -> list[dict[str, Any]]:
    ids = iter(["run-1", "run-2"])
    return lineage.declared_events(
        "gridprice_twin", INPUTS, NOW, "/twin/landing/raw", new_run_id=lambda: next(ids)
    )


def test_one_complete_event_per_table_named_like_the_listener() -> None:
    bronze, silver = _events()

    assert bronze["eventType"] == "COMPLETE"
    assert bronze["eventTime"] == "2026-12-09T11:00:00+00:00"
    assert bronze["run"] == {"runId": "run-1"}
    assert bronze["job"]["namespace"] == "gridprice_twin"
    assert bronze["job"]["name"] == "spark_pipelines.bronze.readings"
    assert bronze["inputs"] == [{"namespace": "file", "name": "/twin/landing/raw/readings"}]
    assert bronze["outputs"] == [
        {"namespace": "unitycatalog://uc:8080", "name": "gridprice_twin.bronze.readings"}
    ]
    assert [d["name"] for d in silver["inputs"]] == [
        "gridprice_twin.bronze.readings",
        "gridprice_twin.bronze.meters",
    ]


def test_every_event_says_its_lineage_is_declared() -> None:
    for event in _events():
        facet = event["job"]["facets"]["documentation"]
        assert facet["description"].startswith("Declared lineage")
        assert facet["_schemaURL"].endswith("DocumentationJobFacet")
        assert event["schemaURL"].endswith("#/$defs/RunEvent")


class _Response:
    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_send_posts_each_event_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    posted: list[tuple[str, dict[str, Any], float]] = []

    def urlopen(request: Any, timeout: float) -> _Response:
        posted.append((request.full_url, json.loads(request.data), timeout))
        assert request.get_header("Content-type") == "application/json"
        return _Response()

    monkeypatch.setattr(lineage.urllib.request, "urlopen", urlopen)

    assert lineage.send("http://marquez:5000/", _events()) == 2
    assert [url for url, _, _ in posted] == ["http://marquez:5000/api/v1/lineage"] * 2
    assert posted[1][1]["job"]["name"] == "spark_pipelines.silver.readings"
    assert posted[0][2] == 5.0


def test_send_refuses_urls_that_are_not_http() -> None:
    with pytest.raises(ValueError, match="not an HTTP URL"):
        lineage.send("file:///etc/passwd", _events())


def test_send_lets_connection_errors_through_for_the_caller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def urlopen(*_: object, **__: object) -> _Response:
        raise OSError("Name or service not known")

    monkeypatch.setattr(lineage.urllib.request, "urlopen", urlopen)

    with pytest.raises(OSError, match="Name or service"):
        lineage.send("http://marquez:5000", _events())
