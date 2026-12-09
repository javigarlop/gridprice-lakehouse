"""The twin's role sessions stay apart from what holds the admin token (ADR 0012, audit 2026-12-08).

Static checks of infra/compose/compose.yml, so CI catches a change that would undo a fix:
- Leak A: role sessions don't mount uc-conf, where the admin token is;
- Leak C: they don't share the jobs' Ivy cache (a replaced jar would run with the admin token);
- Leak D: their network holds uc only, not Dagster or Postgres, and is internal, so the
  laptop's published ports (host.docker.internal) are out of reach too.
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
        if name not in (*ROLE_SERVICES, "role-cache"):
            assert "ivy-cache-role" not in volume_sources(service), name


def test_the_role_network_has_no_route_out() -> None:
    """Leak D's bypass: on Docker Desktop, host.docker.internal reaches the laptop's ports."""
    compose: dict[str, Any] = yaml.safe_load(COMPOSE.read_text())
    assert compose["networks"]["role"] == {"internal": True}


def test_the_cache_filler_holds_nothing_worth_taking(services: dict[str, Any]) -> None:
    """role-cache is online, so it gets no token, no warehouse and no other service to reach."""
    filler = services["role-cache"]
    assert volume_sources(filler) == {"./spark", "ivy-cache-role"}
    assert networks(filler) == {"role-cache"}
    assert "environment" not in filler
    sharing = {name for name, service in services.items() if "role-cache" in networks(service)}
    assert sharing == {"role-cache"}


def test_the_cache_filler_never_loads_what_a_role_wrote(services: dict[str, Any]) -> None:
    """Leak E (audit 2026-12-08): a jar planted in ivy-cache-role ran in role-cache, online."""
    command = " ".join(services["role-cache"]["command"])
    assert "spark.jars.ivy=/tmp/ivy" in command
    assert "spark.jars.ivy=/root/.ivy2.5.2" not in command


def test_the_python_role_session_never_builds_the_jobs_image(services: dict[str, Any]) -> None:
    """Building it here retagged the image, so the next twin-up recreated dagster-code."""
    assert "build" not in services["python-role"]


LINEAGE_SERVICES = ("marquez-db", "marquez", "marquez-web")


@pytest.mark.parametrize("name", ROLE_SERVICES)
def test_a_role_session_sends_no_lineage(services: dict[str, Any], name: str) -> None:
    # Its queries would reach Marquez's graph; the role network has no route there anyway.
    assert "OPENLINEAGE_URL" not in services[name].get("environment", {})


def test_lineage_is_opt_in_and_published_on_localhost_only(services: dict[str, Any]) -> None:
    # ADR 0018: Docker's memory goes to the pipeline, so Marquez starts only when asked.
    for name in LINEAGE_SERVICES:
        assert services[name]["profiles"] == ["lineage"], name
        for port in services[name].get("ports", []):
            assert str(port).startswith("127.0.0.1:"), f"{name} publishes {port}"
    # Marquez by default; CI empties it with TWIN_OPENLINEAGE_URL= (ADR 0019).
    url = services["dagster-code"]["environment"]["OPENLINEAGE_URL"]
    assert url == "${TWIN_OPENLINEAGE_URL-http://marquez:5000}"
