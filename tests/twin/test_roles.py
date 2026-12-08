"""Role isolation on the twin: what each role can read through Unity Catalog OSS (ADR 0012).

The twin's counterpart of the Databricks role checks (ADR 0009): the grants from
``governance/oss/grants.yml`` (make twin-grants), queried as each role's user. Runs on the
twin's own catalog, read-only, in the python-role service, which has no admin token
(make test-twin-roles; ADR 0012, audit 2026-12-08). Each role's token comes from the
environment (``TWIN_TOKEN_<ROLE>``), signed by Mint.java in the uc container.

Reads only. A refused write doesn't fail, it hangs in Delta's commit retries and leaves files
behind (ADR 0012), so writes were checked once by the probe, not on every run.

**Catalog level only** (ADR 0004): any process that sees ``.twin/warehouse/`` reads the files
without a grant. This test proves what UC allows, not what the disk allows.

One Spark JVM at a time, in a subprocess per role: a session keeps the token it started with,
and two JVMs together don't fit in the container (see test_redelivery).
"""

import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

ROLES = ("engineer", "analyst", "auditor", "analyst_es")
TOKENS = {role: os.environ.get(f"TWIN_TOKEN_{role.upper()}", "") for role in ROLES}
if not all(TOKENS.values()):
    pytest.skip("no role tokens: run make test-twin-roles", allow_module_level=True)

TABLES = (
    "marts.monthly_bill",
    "marts.customers_masked",
    "marts.customers_masked_es",
    "gold.consumption_cost",
    "silver.customers",
    "pii.customer_vault",
    "pii.erasure_audit",
    "pii.erased_customers",
)

# What each role may read; every other table in TABLES must be refused.
ALLOWED = {
    "engineer": set(TABLES),
    "analyst": {"marts.monthly_bill", "marts.customers_masked", "marts.customers_masked_es"},
    "auditor": {"marts.customers_masked", "pii.erasure_audit", "pii.erased_customers"},
    # The twin's counterpart of the Databricks row filter by country (ADR 0014).
    "analyst_es": {"marts.customers_masked_es"},
}

PROBE = """
import json, sys
from pyspark.sql import SparkSession
token, tables = sys.argv[1], json.loads(sys.argv[2])
spark = (SparkSession.builder.appName("role-check")
         .config("spark.sql.catalog.gridprice_twin.token", token).getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
result = {}
# Leak A of the 2026-12-08 audit: a role's session read the admin token as a file.
try:
    spark.read.text("/twin/uc-conf/token.txt").count()
    result["admin_token_file"] = "read"
except Exception as error:
    result["admin_token_file"] = "refused"
for table in tables:
    try:
        result[table] = {"rows": spark.table(table).count()}
    except Exception as error:
        result[table] = {"error": next((line.strip() for line in str(error).splitlines()
                                        if "HTTP" in line), str(error).splitlines()[0])[:200]}
if "marts.customers_masked" in tables and "rows" in result["marts.customers_masked"]:
    row = spark.sql(
        "SELECT count_if(first_name <> '***') AS clear_names, "
        "count_if(email NOT LIKE '***@%') AS clear_emails, "
        "count_if(date_of_birth IS NOT NULL) AS dates_of_birth "
        "FROM marts.customers_masked").first()
    result["masked_check"] = row.asDict()
print("RESULT " + json.dumps(result))
spark.stop()
"""


def read_as(role: str) -> dict[str, Any]:
    process = subprocess.run(  # noqa: S603 - fixed command, no user input
        [sys.executable, "-c", PROBE, TOKENS[role], json.dumps(TABLES)],
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    lines = [line for line in process.stdout.splitlines() if line.startswith("RESULT ")]
    assert lines, f"no result as {role}:\n{process.stderr[-3000:]}"
    result: dict[str, Any] = json.loads(lines[-1].removeprefix("RESULT "))
    return result


@pytest.fixture(scope="module")
def results() -> dict[str, dict[str, Any]]:
    return {role: read_as(role) for role in ROLES}


@pytest.mark.parametrize("role", ROLES)
@pytest.mark.parametrize("table", TABLES)
def test_role_reads_only_what_it_is_granted(
    results: dict[str, dict[str, Any]], role: str, table: str
) -> None:
    outcome = results[role][table]
    if table in ALLOWED[role]:
        assert "rows" in outcome, f"{role} should read {table}: {outcome}"
        # The erasure tables may still be empty; every other table has rows.
        if table not in ("pii.erasure_audit", "pii.erased_customers"):
            assert outcome["rows"] > 0, f"{role} reads {table}, but it is empty: {outcome}"
    else:
        assert "error" in outcome, f"{role} read {table}, which it isn't granted: {outcome}"
        assert "403" in outcome["error"], f"{role} on {table}: not a UC refusal: {outcome}"


@pytest.mark.parametrize("role", ["analyst", "auditor"])
def test_the_masked_customers_hold_no_clear_pii(
    results: dict[str, dict[str, Any]], role: str
) -> None:
    assert results[role]["masked_check"] == {
        "clear_names": 0,
        "clear_emails": 0,
        "dates_of_birth": 0,
    }


def test_the_vault_and_its_masked_copy_have_the_same_customers(
    results: dict[str, dict[str, Any]],
) -> None:
    engineer = results["engineer"]
    assert engineer["pii.customer_vault"]["rows"] == engineer["marts.customers_masked"]["rows"]


def test_the_session_container_holds_no_admin_token() -> None:
    """Leak A (audit 2026-12-08): the admin token was a readable file in role sessions."""
    assert not Path("/twin/uc-conf").exists(), "role sessions must not mount uc-conf"
    defaults = Path("/opt/spark/conf/spark-defaults.conf").read_text()
    assert TOKENS["analyst"] in defaults, "the session's default token should be the analyst's"


@pytest.mark.parametrize("role", ROLES)
def test_no_role_can_read_the_admin_token(results: dict[str, dict[str, Any]], role: str) -> None:
    assert results[role]["admin_token_file"] == "refused"  # noqa: S105 - an outcome, not a secret


@pytest.mark.parametrize(
    ("host", "port"), [("postgres", 5432), ("dagster-webserver", 3000), ("dagster-code", 4000)]
)
def test_a_role_session_cannot_reach_dagster_or_postgres(host: str, port: int) -> None:
    """Leak D (audit 2026-12-08): Dagster's API could launch admin jobs; Postgres held its runs.

    Off the default network, the name doesn't even resolve.
    """
    with pytest.raises(socket.gaierror):
        socket.create_connection((host, port), timeout=5).close()


def test_a_role_session_can_reach_unity_catalog() -> None:
    """The control for the test above: the role network still has uc."""
    socket.create_connection(("uc", 8080), timeout=5).close()


def reachable(host: str, port: int) -> bool:
    try:
        socket.create_connection((host, port), timeout=5).close()
    except OSError:
        return False
    return True


@pytest.mark.parametrize("port", [3000, 4041, 8090, 5432, 5433])
def test_a_role_session_cannot_reach_the_laptops_ports(port: int) -> None:
    """Leak D's bypass (audit 2026-12-08): Docker Desktop's host.docker.internal reached the ports
    the laptop publishes (Dagster's UI on 3000, a run's Spark UI on 4041) and its own services
    (Postgres on 5432 and 5433). The role network is internal, so there is no route out."""
    assert not reachable("host.docker.internal", port)
    assert not reachable("192.168.65.254", port)  # Docker Desktop's host address, by IP
