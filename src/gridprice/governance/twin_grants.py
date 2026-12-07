"""Make the twin's Unity Catalog OSS grants match ``governance/oss/grants.yml`` (ADR 0012).

Creates the role users that are missing, then for each securable adds the privileges a role
lacks and revokes the ones it holds but isn't given. The catalog and every schema in it are
reconciled, listed or not, so a grant made by hand on a schema shows up and is undone. Tables
are reconciled only when listed. Principals that aren't roles (admin, anyone else) are never
touched. Safe to re-run: a second run changes nothing.

Runs as the server's admin: in Dagster's pipeline_job after dbt (asset governance/twin_grants,
gridprice_orchestration.governance), or by hand in a one-off dagster-code container
(make twin-grants):
    python -m gridprice.governance.twin_grants /opt/gridprice/governance/oss/grants.yml
"""

import json
import os
import sys
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SECURABLE_TYPES = ("catalog", "schema", "table")
# Privilege names as UC OSS 0.7 takes them in a permissions PATCH.
PRIVILEGES = frozenset(
    {"USE CATALOG", "USE SCHEMA", "SELECT", "MODIFY", "CREATE SCHEMA", "CREATE TABLE"}
)

Grants = dict[str, frozenset[str]]  # principal -> privileges, on one securable


@dataclass(frozen=True)
class Config:
    catalog: str
    users: dict[str, str]  # role -> user (email)
    grants: dict[tuple[str, str], Grants]  # (securable type, full name) -> grants by principal


def load(path: Path) -> Config:
    """Read and check ``grants.yml``; grants come back keyed by user, not by role name."""
    raw = yaml.safe_load(path.read_text())
    users: dict[str, str] = raw["users"]
    grants: dict[tuple[str, str], Grants] = {}
    for securable, by_role in raw["grants"].items():
        kind, _, name = securable.partition(" ")
        if kind not in SECURABLE_TYPES or not name:
            raise ValueError(f"{securable!r}: expected '<catalog|schema|table> <full name>'")
        if name.split(".")[0] != raw["catalog"]:
            raise ValueError(f"{securable!r} is outside catalog {raw['catalog']}")
        given: Grants = {}
        for role, privileges in by_role.items():
            if role not in users:
                raise ValueError(f"{securable!r}: unknown role {role!r}")
            unknown = set(privileges) - PRIVILEGES
            if unknown:
                raise ValueError(f"{securable!r}, {role}: unknown privileges {sorted(unknown)}")
            given[users[role]] = frozenset(privileges)
        grants[(kind, name)] = given
    return Config(raw["catalog"], users, grants)


def changes(desired: Grants, current: Grants, managed: set[str]) -> list[dict[str, Any]]:
    """The ``changes`` of a permissions PATCH that turns ``current`` into ``desired``.

    Only principals in ``managed`` (the role users) are changed; an empty list means nothing
    to do.
    """
    result = []
    for principal in sorted(managed):
        want = desired.get(principal, frozenset())
        have = current.get(principal, frozenset())
        change: dict[str, Any] = {"principal": principal}
        if add := sorted(want - have):
            change["add"] = add
        if remove := sorted(have - want):
            change["remove"] = remove
        if len(change) > 1:
            result.append(change)
    return result


class UnityCatalog:
    """The few REST calls this needs, as the server's admin."""

    def __init__(self, uri: str, token: str) -> None:
        self.api = f"{uri}/api/2.1/unity-catalog"
        self.scim = f"{uri}/api/1.0/unity-control/scim2/Users"
        self.token = token

    def call(self, method: str, url: str, body: object = None) -> Any:
        request = urllib.request.Request(  # noqa: S310 - the twin's local UC URL
            url,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
                text = response.read().decode()
        except urllib.error.HTTPError as error:
            detail = error.read().decode()[:300]
            raise RuntimeError(f"{method} {url}: HTTP {error.code} {detail}") from error
        return json.loads(text) if text else {}

    def users(self) -> set[str]:
        resources = self.call("GET", self.scim).get("Resources", [])
        return {email["value"] for user in resources for email in user.get("emails", [])}

    def create_user(self, email: str) -> None:
        body = {
            "displayName": email.split("@", maxsplit=1)[0],
            "emails": [{"primary": True, "value": email}],
        }
        self.call("POST", self.scim, body)

    def schemas(self, catalog: str) -> list[str]:
        result = self.call("GET", f"{self.api}/schemas?catalog_name={catalog}")
        return [f"{catalog}.{schema['name']}" for schema in result.get("schemas", [])]

    def grants(self, kind: str, name: str) -> Grants:
        result = self.call("GET", f"{self.api}/permissions/{kind}/{name}")
        return {
            assignment["principal"]: frozenset(assignment.get("privileges", []))
            for assignment in result.get("privilege_assignments", [])
        }

    def update(self, kind: str, name: str, patch: list[dict[str, Any]]) -> None:
        self.call("PATCH", f"{self.api}/permissions/{kind}/{name}", {"changes": patch})


def admin() -> UnityCatalog:
    """The twin's UC as the server's admin, with the token the server writes at every start."""
    token = Path(os.environ.get("UC_TOKEN_FILE", "/twin/uc-conf/token.txt")).read_text().strip()
    return UnityCatalog(os.environ["UC_URI"], token)


def apply(config: Config, uc: UnityCatalog, log: Callable[[str], None] = print) -> int:
    """Create missing users and reconcile the grants; returns the number of changes made."""
    made = 0
    existing = uc.users()
    for role, email in config.users.items():
        if email not in existing:
            uc.create_user(email)
            log(f"created user {email} ({role})")
            made += 1

    managed = set(config.users.values())
    securables = [("catalog", config.catalog)]
    securables += [("schema", name) for name in uc.schemas(config.catalog)]
    securables += [key for key in config.grants if key not in securables]
    for kind, name in securables:
        desired = config.grants.get((kind, name), {})
        patch = changes(desired, uc.grants(kind, name), managed)
        if patch:
            uc.update(kind, name, patch)
            for change in patch:
                log(f"{kind} {name}: {change}")
            made += len(patch)
        else:
            log(f"{kind} {name}: up to date")
    return made


def main() -> None:
    made = apply(load(Path(sys.argv[1])), admin())
    print(f"{made} change(s)" if made else "no changes: the grants match grants.yml")


if __name__ == "__main__":
    main()
