"""Phase 4 probe: how Unity Catalog OSS 0.7.0 grants behave, before the twin turns them on.

Spike 3 (ADR 0004) granted on tables only. The twin's design depends on four more answers:

1. Does SELECT granted on a schema reach its tables, including tables created after the grant?
2. Does USE SCHEMA + SELECT granted on the catalog reach every schema and table in it?
3. Does a table keep its own grants after CREATE OR REPLACE TABLE (what dbt runs)?
4. Can a reader write (INSERT) or create a table?

Run in a one-off dagster-code container against the spike's uc-auth server (make probe-twin-grants).
ADMIN_TOKEN is the server's own token; READER_TOKEN and ENGINEER_TOKEN are signed by Mint.java.
"""

import json
import os
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Callable

from pyspark.sql import SparkSession

UC = "http://uc-auth:8080"
API = f"{UC}/api/2.1/unity-catalog"
SCIM = f"{UC}/api/1.0/unity-control/scim2/Users"
CATALOG = "grants_probe"
READER, ENGINEER = "reader@gridprice.test", "engineer@gridprice.test"
CHECK_TIMEOUT = 90


def call(method: str, url: str, token: str, body: object = None) -> tuple[int, str]:
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        url,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def session(token: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName("probe-twin-grants")
        .config(f"spark.sql.catalog.{CATALOG}", "io.unitycatalog.spark.UCSingleCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.uri", UC)
        .config(f"spark.sql.catalog.{CATALOG}.token", token)
        .config("spark.sql.catalogImplementation", "in-memory")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def grant(token: str, securable: str, name: str, principal: str, *privileges: str) -> None:
    body = {"changes": [{"principal": principal, "add": list(privileges)}]}
    status, text = call("PATCH", f"{API}/permissions/{securable}/{name}", token, body)
    print(f"grant {', '.join(privileges)} on {securable} {name} to {principal}: {status}")
    if status != 200:  # noqa: PLR2004
        sys.exit(f"grant failed: {text[:300]}")


def table(spark: SparkSession, name: str, value: int) -> None:
    spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{name} USING DELTA AS SELECT {value} AS x")


def setup() -> None:
    token = os.environ["ADMIN_TOKEN"]
    print("catalog:", call("POST", f"{API}/catalogs", token, {"name": CATALOG})[0])
    for schema in ("open", "closed"):
        body = {"name": schema, "catalog_name": CATALOG}
        print(f"schema {schema}:", call("POST", f"{API}/schemas", token, body)[0])
    for email in (READER, ENGINEER):
        user = {"displayName": email.split("@")[0], "emails": [{"primary": True, "value": email}]}
        print(f"user {email}:", call("POST", SCIM, token, user)[0])

    spark = session(token)
    table(spark, "open.before_grant", 1)
    table(spark, "closed.secret", 2)
    table(spark, "closed.granted", 3)

    grant(token, "catalog", CATALOG, READER, "USE CATALOG")
    grant(token, "schema", f"{CATALOG}.open", READER, "USE SCHEMA", "SELECT")
    grant(token, "schema", f"{CATALOG}.closed", READER, "USE SCHEMA")
    grant(token, "table", f"{CATALOG}.closed.granted", READER, "SELECT")
    grant(token, "catalog", CATALOG, ENGINEER, "USE CATALOG", "USE SCHEMA", "SELECT")

    table(spark, "open.after_grant", 4)
    # What dbt's table materialization runs on a rebuild: does the table-level grant survive?
    table(spark, "closed.granted", 5)
    spark.stop()

    status, text = call("GET", f"{API}/permissions/table/{CATALOG}.closed.granted", token)
    print("grants on closed.granted after CREATE OR REPLACE:", status, text[:300])
    status, text = call("GET", f"{API}/tables/{CATALOG}.closed.granted", token)
    print("owner of closed.granted:", json.loads(text).get("owner") if status == 200 else text)  # noqa: PLR2004


def attempt(action: Callable[[], object]) -> tuple[str, object]:
    """Run one access attempt: allowed, denied (an error), or blocked (no answer in time).

    A write UC refuses doesn't fail: Delta's UC commit client retries the refused commit with
    sleeps, apparently forever (seen 2026-12-04: an INSERT still retrying after 13 minutes).
    So each attempt runs in a daemon thread and gives up after CHECK_TIMEOUT seconds.
    """
    result: list[tuple[str, object]] = []

    def target() -> None:
        try:
            result.append(("allowed", action()))
        except Exception as error:  # noqa: BLE001 - any failure counts as denied; we print it
            text = str(error).splitlines()
            lines = [line for line in text if "HTTP 4" in line or "PERMISSION" in line]
            result.append(("denied", (lines or text or ["?"])[0].strip()[:160]))

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(CHECK_TIMEOUT)
    if thread.is_alive():
        return "blocked", f"no answer after {CHECK_TIMEOUT} s (commit retrying?)"
    return result[0]


def check(label: str, expected: str, action: Callable[[], object]) -> bool:
    """Print one check's verdict; True if it was blocked (its thread is still running)."""
    outcome, detail = attempt(action)
    if expected == "?":
        verdict = "PROBE QUESTION"
    elif outcome == expected or (expected == "denied" and outcome == "blocked"):
        verdict = "as expected"
    else:
        verdict = "UNEXPECTED"
    print(f"[{verdict}] {label}: {outcome} -> {detail}", flush=True)
    return outcome == "blocked"


def as_role(token_var: str, cases: list[tuple[str, str, str]]) -> None:
    spark = session(os.environ[token_var])

    def run(sql: str) -> object:
        return [tuple(r) for r in spark.sql(sql).collect()]

    blocked = [check(label, expected, lambda sql=sql: run(sql)) for label, expected, sql in cases]
    if any(blocked):
        # A blocked commit keeps retrying in the JVM; stopping Spark could wait on it.
        os._exit(0)
    spark.stop()


def reader() -> None:
    as_role(
        "READER_TOKEN",
        [
            (
                "schema SELECT: table made before the grant",
                "?",
                "SELECT * FROM grants_probe.open.before_grant",
            ),
            (
                "schema SELECT: table made after the grant",
                "?",
                "SELECT * FROM grants_probe.open.after_grant",
            ),
            (
                "table SELECT kept after CREATE OR REPLACE",
                "?",
                "SELECT * FROM grants_probe.closed.granted",
            ),
            ("no grant on the table", "denied", "SELECT * FROM grants_probe.closed.secret"),
            (
                "INSERT with SELECT only",
                "denied",
                "INSERT INTO grants_probe.open.before_grant VALUES (9)",
            ),
            (
                "CREATE TABLE without CREATE TABLE",
                "denied",
                "CREATE TABLE grants_probe.open.mine USING DELTA AS SELECT 1 AS x",
            ),
        ],
    )


def engineer() -> None:
    as_role(
        "ENGINEER_TOKEN",
        [
            ("catalog SELECT: open schema", "?", "SELECT * FROM grants_probe.open.after_grant"),
            ("catalog SELECT: closed schema", "?", "SELECT * FROM grants_probe.closed.secret"),
            (
                "INSERT with SELECT only",
                "denied",
                "INSERT INTO grants_probe.closed.secret VALUES (9)",
            ),
        ],
    )


if __name__ == "__main__":
    {"setup": setup, "reader": reader, "engineer": engineer}[sys.argv[1]]()
