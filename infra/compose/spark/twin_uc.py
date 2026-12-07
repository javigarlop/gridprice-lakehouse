"""Unity Catalog OSS REST helpers shared by Spark jobs on the twin (smoke test, Dagster assets).

Spark can't create catalogs in Unity Catalog OSS, so jobs create the catalog and schema they
need through the REST API first. Authorization is on (ADR 0012): every call sends the admin
token, which the uc server writes to its config folder (the uc-conf volume) at every start.
"""

import json
import os
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

UC_API = os.environ["UC_URI"] + "/api/2.1/unity-catalog"
CATALOG = "gridprice_twin"
TOKEN_FILE = Path(os.environ.get("UC_TOKEN_FILE", "/twin/uc-conf/token.txt"))


def headers() -> dict[str, str]:
    """The headers of a REST call to UC as the admin: JSON, and the server's current token."""
    token = TOKEN_FILE.read_text().strip()
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def ensure(path: str, body: dict[str, str]) -> None:
    """POST a catalog or schema to Unity Catalog; an existing one is left as it is."""
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        f"{UC_API}/{path}",
        data=json.dumps(body).encode(),
        headers=headers(),
        method="POST",
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()  # noqa: S310 - fixed local URL
        print(f"created {path[:-1]} {body['name']}")
    except urllib.error.HTTPError as error:
        if "ALREADY_EXISTS" not in error.read().decode():
            raise
        print(f"{path[:-1]} {body['name']} already exists")


def ensure_schema(schema: str, comment: str) -> None:
    """Create the twin catalog and one of its schemas if they don't exist yet."""
    ensure("catalogs", {"name": CATALOG, "comment": "Open-source twin of gridprice_<env>"})
    ensure("schemas", {"name": schema, "catalog_name": CATALOG, "comment": comment})


def get(path: str) -> Any:
    """GET a Unity Catalog REST path as the admin; the parsed JSON body."""
    request = urllib.request.Request(f"{UC_API}/{path}", headers=headers())  # noqa: S310
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 - fixed local URL
        return json.load(response)


def table_ids() -> set[str]:
    """The ID of every table in every catalog: each managed table's storage folder name."""
    ids = set()
    for catalog in get("catalogs").get("catalogs", []):
        name = catalog["name"]
        for schema in get(f"schemas?catalog_name={name}").get("schemas", []):
            query = f"catalog_name={name}&schema_name={schema['name']}&max_results=1000"
            ids.update(table["table_id"] for table in get(f"tables?{query}").get("tables", []))
    return ids
