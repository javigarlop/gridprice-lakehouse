"""The twin's role sessions stay apart from what holds the admin token (ADR 0012, audit 2026-12-08).

Static checks of infra/compose/compose.yml, so CI catches a change that would undo a fix:
- Leak A: role sessions don't mount uc-conf, where the admin token is;
- Leak C: they don't share the jobs' Ivy cache (a replaced jar would run with the admin token);
- Leak D: their network holds uc only, not Dagster or Postgres.
"""

from pathlib import Path
from typing import Any

import pytest
import yaml

COMPOSE = Path(__file__).parents[1] / "infra" / "compose" / "compose.yml"
ROLE_SERVICES = ("spark-role", "python-role")
ADMIN_ONLY_VOLUMES = {"uc-conf", "ivy-cache"}
ADMIN_TOKEN_FILE = "/twin/uc-conf/token.txt"  # noqa: S105 - a path, not a secret


@pytest.fixture(scope="module")
def services() -> dict[str, Any]:
    compose: dict[str, Any] = yaml.safe_load(COMPOSE.read_text())
    result: dict[str, Any] = compose["services"]
    return result


def volume_sources(service: dict[str, Any]) -> set[str]:
    return {str(volume).split(":", 1)[0] for volume in service.get("volumes", [])}


def networks(service: dict[str, Any]) -> set[str]:
    return set(service.get("networks", ["default"]))


@pytest.mark.parametrize("name", ROLE_SERVICES)
def test_a_role_session_mounts_nothing_the_jobs_trust(services: dict[str, Any], name: str) -> None:
    sources = volume_sources(services[name])
    assert not sources & ADMIN_ONLY_VOLUMES, f"{name} mounts {sources & ADMIN_ONLY_VOLUMES}"
    assert "ivy-cache-role" in sources


@pytest.mark.parametrize("name", ROLE_SERVICES)
def test_a_role_session_has_no_admin_token_to_fall_back_on(
    services: dict[str, Any], name: str
) -> None:
    environment = services[name]["environment"]
    assert environment["UC_TOKEN_FILE"] != ADMIN_TOKEN_FILE
    assert "DAGSTER_PG_PASSWORD" not in environment


@pytest.mark.parametrize("name", ROLE_SERVICES)
def test_a_role_session_is_only_on_the_role_network(services: dict[str, Any], name: str) -> None:
    assert networks(services[name]) == {"role"}


def test_only_uc_shares_the_role_network(services: dict[str, Any]) -> None:
    on_role = {name for name, service in services.items() if "role" in networks(service)}
    assert on_role == {"uc", *ROLE_SERVICES}


def test_no_job_mounts_the_role_cache(services: dict[str, Any]) -> None:
    for name, service in services.items():
        if name not in ROLE_SERVICES:
            assert "ivy-cache-role" not in volume_sources(service), name
