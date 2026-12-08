"""The twin's grants reconciler (gridprice.governance.twin_grants), against a fake UC."""

from pathlib import Path
from typing import Any

import pytest

from gridprice.governance.twin_grants import Config, Grants, apply, changes, load

REPO = Path(__file__).resolve().parents[1]
E, A, U = "engineer@gridprice.test", "analyst@gridprice.test", "auditor@gridprice.test"
ES = "analyst_es@gridprice.test"


class FakeUC:
    """Users, schemas and grants in memory; records every PATCH."""

    def __init__(self, schemas: list[str], grants: dict[tuple[str, str], Grants]) -> None:
        self.user_list: set[str] = set()
        self.schema_list = schemas
        self.state = grants
        self.patches: list[tuple[str, str, list[dict[str, Any]]]] = []

    def users(self) -> set[str]:
        return set(self.user_list)

    def create_user(self, email: str) -> None:
        self.user_list.add(email)

    def schemas(self, catalog: str) -> list[str]:
        return [f"{catalog}.{name}" for name in self.schema_list]

    def grants(self, kind: str, name: str) -> Grants:
        return dict(self.state.get((kind, name), {}))

    def update(self, kind: str, name: str, patch: list[dict[str, Any]]) -> None:
        self.patches.append((kind, name, patch))
        current = dict(self.state.get((kind, name), {}))
        for change in patch:
            held = set(current.get(change["principal"], frozenset()))
            held |= set(change.get("add", []))
            held -= set(change.get("remove", []))
            current[change["principal"]] = frozenset(held)
        self.state[(kind, name)] = current


def test_the_repo_file_loads_with_the_adr_0012_grants() -> None:
    config = load(REPO / "governance" / "oss" / "grants.yml")
    assert config.users == {"engineer": E, "analyst": A, "auditor": U, "analyst_es": ES}
    assert config.grants[("catalog", "gridprice_twin")][E] == {
        "USE CATALOG",
        "USE SCHEMA",
        "SELECT",
    }
    assert config.grants[("schema", "gridprice_twin.marts")] == {
        A: {"USE SCHEMA", "SELECT"},
        U: {"USE SCHEMA"},
        ES: {"USE SCHEMA"},
    }
    # The ES analyst reads Spain's masked customers only: the twin has no row filters.
    assert config.grants[("table", "gridprice_twin.marts.customers_masked_es")] == {ES: {"SELECT"}}
    # On pii, the auditor reads the erasure trail only, never the vault: the twin has no masks.
    pii = {name: grants for (_, name), grants in config.grants.items() if ".pii" in name}
    assert pii == {
        "gridprice_twin.pii": {U: {"USE SCHEMA"}},
        "gridprice_twin.pii.erasure_requests": {U: {"SELECT"}},
        "gridprice_twin.pii.erasure_audit": {U: {"SELECT"}},
        "gridprice_twin.pii.erased_customers": {U: {"SELECT"}},
    }


@pytest.mark.parametrize(
    ("text", "error"),
    [
        ("view gridprice_twin.marts.x:\n    analyst: [SELECT]", "expected"),
        ("schema other.marts:\n    analyst: [SELECT]", "outside catalog"),
        ("schema gridprice_twin.marts:\n    intern: [SELECT]", "unknown role"),
        ("schema gridprice_twin.marts:\n    analyst: [ALL PRIVILEGES]", "unknown privileges"),
    ],
)
def test_load_rejects_a_bad_file(tmp_path: Path, text: str, error: str) -> None:
    path = tmp_path / "grants.yml"
    path.write_text(
        "catalog: gridprice_twin\nusers:\n  analyst: a@x\ngrants:\n  " + text.replace("\n", "\n  ")
    )
    with pytest.raises(ValueError, match=error):
        load(path)


def test_changes_adds_and_revokes_only_for_role_users() -> None:
    desired = {A: frozenset({"USE SCHEMA", "SELECT"})}
    current = {A: frozenset({"USE SCHEMA", "MODIFY"}), "admin": frozenset({"SELECT"})}
    assert changes(desired, current, {A, U}) == [
        {"principal": A, "add": ["SELECT"], "remove": ["MODIFY"]}
    ]
    assert changes(desired, {A: desired[A]}, {A, U}) == []


def config() -> Config:
    return Config(
        "c",
        {"analyst": A, "auditor": U},
        {
            ("catalog", "c"): {A: frozenset({"USE CATALOG"}), U: frozenset({"USE CATALOG"})},
            ("schema", "c.marts"): {A: frozenset({"USE SCHEMA", "SELECT"})},
            ("table", "c.marts.t"): {U: frozenset({"SELECT"})},
        },
    )


def test_apply_creates_users_grants_and_revokes_a_grant_made_by_hand() -> None:
    by_hand = {("schema", "c.pii"): {U: frozenset({"USE SCHEMA", "SELECT"})}}
    uc = FakeUC(["marts", "pii"], by_hand)
    assert apply(config(), uc) == 7  # noqa: PLR2004 - 2 users, catalog x2, marts, pii, table
    assert uc.user_list == {A, U}
    assert uc.state[("schema", "c.pii")][U] == frozenset()
    assert uc.state[("table", "c.marts.t")] == {U: {"SELECT"}}
    assert uc.state[("schema", "c.marts")] == {A: {"USE SCHEMA", "SELECT"}}


def test_apply_twice_changes_nothing_the_second_time() -> None:
    uc = FakeUC(["marts"], {("schema", "c.marts"): {"admin": frozenset({"SELECT"})}})
    apply(config(), uc)
    uc.patches.clear()
    assert apply(config(), uc) == 0
    assert uc.patches == []
    assert uc.state[("schema", "c.marts")]["admin"] == {"SELECT"}  # not a role: left alone
