import importlib
import importlib.metadata

import pytest

import gridprice


def test_version_matches_project_metadata() -> None:
    assert gridprice.__version__ == "0.1.0"


def test_version_falls_back_when_run_from_source(monkeypatch: pytest.MonkeyPatch) -> None:
    def not_installed(name: str) -> str:
        raise importlib.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(importlib.metadata, "version", not_installed)
    try:
        assert importlib.reload(gridprice).__version__ == "0+source"
    finally:
        monkeypatch.undo()
        importlib.reload(gridprice)
