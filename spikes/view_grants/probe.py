"""Spike 3: can a UC OSS user read a view without SELECT on its base table?

Run in a one-off dagster-code container against the uc-auth server (make spike-view-grants):

    python probe.py setup      as admin: base table, masked view, masked table, analyst, grants
    python probe.py analyst    as analyst: what the analyst can and can't read
    python probe.py control    grant SELECT on the base table too, then query the view again

Tokens come from the environment: ADMIN_TOKEN (the server's own service token) and
ANALYST_TOKEN (signed by Mint.java).
"""

import json
import os
import shutil
import sys
import urllib.error
import urllib.request
from collections.abc import Callable

from pyspark.sql import SparkSession

UC = "http://uc-auth:8080"
API = f"{UC}/api/2.1/unity-catalog"
SCIM = f"{UC}/api/1.0/unity-control/scim2/Users"
CATALOG, SCHEMA = "gridprice_twin", "crm"
BASE = f"{CATALOG}.{SCHEMA}.customers"
VIEW = f"{CATALOG}.{SCHEMA}.customers_masked"
MASKED_TABLE = f"{CATALOG}.{SCHEMA}.customers_masked_tbl"
WAREHOUSE = "/twin/warehouse/spike_view_grants"
ANALYST = "analyst@gridprice.test"
MASK = "concat('**** ', right(iban, 4)) AS iban_masked"


def call(method: str, url: str, token: str, body: object = None) -> tuple[int, str]:
    """One REST call to uc-auth; returns the HTTP status and the start of the response."""
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        url,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            return response.status, response.read().decode()[:200]
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()[:200]


def session(token: str) -> SparkSession:
    """A Spark session whose gridprice_twin catalog is uc-auth, signed in with this token."""
    spark = (
        SparkSession.builder.appName("spike-view-grants")
        .config(f"spark.sql.catalog.{CATALOG}.uri", UC)
        .config(f"spark.sql.catalog.{CATALOG}.token", token)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def grant(token: str, securable: str, name: str, privilege: str) -> None:
    body = {"changes": [{"principal": ANALYST, "add": [privilege]}]}
    status, text = call("PATCH", f"{API}/permissions/{securable}/{name}", token, body)
    print(f"grant {privilege} on {securable} {name}: {status}")
    if status != 200:  # noqa: PLR2004
        sys.exit(f"grant failed: {text}")


def setup() -> None:
    token = os.environ["ADMIN_TOKEN"]
    shutil.rmtree(WAREHOUSE, ignore_errors=True)
    print("catalog:", call("POST", f"{API}/catalogs", token, {"name": CATALOG})[0])
    schema = {"name": SCHEMA, "catalog_name": CATALOG}
    print("schema:", call("POST", f"{API}/schemas", token, schema)[0])
    user = {"displayName": "Analyst", "emails": [{"primary": True, "value": ANALYST}]}
    print("user:", call("POST", SCIM, token, user)[0])

    spark = session(token)
    spark.sql(
        f"CREATE TABLE {BASE} (customer_id INT, name STRING, iban STRING) "
        f"USING DELTA LOCATION 'file://{WAREHOUSE}/customers'"
    )
    spark.sql(
        f"INSERT INTO {BASE} VALUES "  # noqa: S608 - constant
        "(1, 'Ana Lopez', 'ES9121000418450200051332'), (2, 'Jan de Vries', 'NL91ABNA0417164300')"
    )
    spark.sql(f"CREATE VIEW {VIEW} AS SELECT customer_id, {MASK} FROM {BASE}")  # noqa: S608
    spark.sql(
        f"CREATE TABLE {MASKED_TABLE} (customer_id INT, iban_masked STRING) "
        f"USING DELTA LOCATION 'file://{WAREHOUSE}/customers_masked_tbl'"
    )
    spark.sql(f"INSERT INTO {MASKED_TABLE} SELECT customer_id, {MASK} FROM {BASE}")  # noqa: S608
    spark.stop()
    print("created", BASE, VIEW, MASKED_TABLE)

    grant(token, "catalog", CATALOG, "USE CATALOG")
    grant(token, "schema", f"{CATALOG}.{SCHEMA}", "USE SCHEMA")
    grant(token, "table", VIEW, "SELECT")
    grant(token, "table", MASKED_TABLE, "SELECT")
    print("analyst has no grant on", BASE)


def reason(error: Exception) -> str:
    """The line that says why, not py4j's "An error occurred while calling o40.table"."""
    lines = str(error).splitlines()
    for line in lines:
        if "Failed to load table" in line or "HTTP 4" in line:
            return line.strip().removeprefix(": ")[:160]
    return lines[0][:160]


def check(label: str, expected: str, action: Callable[[], object]) -> None:
    """Run one access attempt and compare allowed/denied with what the design expects."""
    try:
        result = action()
        outcome, detail = "allowed", result
    except Exception as error:  # noqa: BLE001 - any failure counts as denied; we print it
        outcome, detail = "denied", reason(error)
    if expected == "?":
        verdict = "SPIKE QUESTION"
    else:
        verdict = "as expected" if outcome == expected else "UNEXPECTED"
    print(f"[{verdict}] {label}: {outcome} -> {detail}")


def rest_get(name: str) -> object:
    status, text = call("GET", f"{API}/tables/{name}", os.environ["ANALYST_TOKEN"])
    if status != 200:  # noqa: PLR2004
        raise PermissionError(f"HTTP {status}: {text}")
    return f"HTTP {status}"


def analyst() -> None:
    spark = session(os.environ["ANALYST_TOKEN"])

    def rows(name: str) -> object:
        return [tuple(r) for r in spark.table(name).collect()]

    check("REST get base table", "denied", lambda: rest_get(BASE))
    check("REST get masked view", "allowed", lambda: rest_get(VIEW))
    check("Spark SELECT masked view", "?", lambda: rows(VIEW))
    check("Spark SELECT base table", "denied", lambda: rows(BASE))
    check("Spark SELECT masked table", "allowed", lambda: rows(MASKED_TABLE))
    check(
        "Spark read base table files by path",
        "?",
        lambda: spark.read.format("delta").load(f"file://{WAREHOUSE}/customers").count(),
    )
    spark.stop()


def control() -> None:
    """Grant SELECT on the base table too: if the view then works, the base table was the block."""
    grant(os.environ["ADMIN_TOKEN"], "table", BASE, "SELECT")
    spark = session(os.environ["ANALYST_TOKEN"])
    check(
        "Spark SELECT masked view, with SELECT on the base table too",
        "allowed",
        lambda: [tuple(r) for r in spark.table(VIEW).collect()],
    )
    spark.stop()


if __name__ == "__main__":
    {"setup": setup, "analyst": analyst, "control": control}[sys.argv[1]]()
