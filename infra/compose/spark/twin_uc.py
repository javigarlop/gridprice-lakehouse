"""Unity Catalog OSS REST helpers shared by Spark jobs on the twin (smoke test, Dagster assets).

Spark can't create catalogs in Unity Catalog OSS, so jobs create the catalog and schema they
need through the REST API first.
"""

import json
import os
import urllib.error
import urllib.request

UC_API = os.environ["UC_URI"] + "/api/2.1/unity-catalog"
CATALOG = "gridprice_twin"


def ensure(path: str, body: dict[str, str]) -> None:
    """POST a catalog or schema to Unity Catalog; an existing one is left as it is."""
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        f"{UC_API}/{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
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
