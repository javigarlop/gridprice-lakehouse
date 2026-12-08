"""Apply the Databricks governance SQL (``governance/databricks/*.sql``): masks, tags, roles.

Runs in the ingest job after ``pii_vault``, every run, so the masks follow the vault: if the
vault is rebuilt (as on dev on 2026-12-03, when a deploy dropped the ``pii`` schema), the next
run masks it again. Every statement is safe to re-run; setting masks and tags adds no Delta
version to the vault (ADR 0010).

Each file is read in name order and split into statements on a ";" at the end of a line, after
``--`` comments are dropped. ``${catalog}`` and the roles' application IDs (``${engineer}``,
``${analyst}``, ``${auditor}``, ``${analyst_es}``) are filled in first.

Run locally against dev with Databricks Connect:
    DATABRICKS_CONFIG_PROFILE=gridprice DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
        uv run python src/gridprice/jobs/governance.py --catalog gridprice_dev \
        --engineer <id> --analyst <id> --auditor <id> --analyst-es <id>
"""

import argparse
import re
import sys
from collections.abc import Iterator
from pathlib import Path
from string import Template

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

# Serverless runs the file with exec(compile(...)), which defines no __file__ (see pii_vault).
_script = globals().get("__file__") or sys.argv[0]
SQL_DIR = Path(_script).resolve().parents[3] / "governance" / "databricks"

_CATALOG = re.compile(r"[a-z][a-z0-9_]*")
_APPLICATION_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def statements(sql: str, **values: str) -> Iterator[str]:
    """The statements of one SQL file, with its ``${name}`` placeholders filled in."""
    # substitute() raises KeyError on a placeholder without a value, so none reaches Spark.
    text = Template(re.sub(r"--[^\n]*", "", sql)).substitute(values)
    for statement in re.split(r";\s*$", text, flags=re.M):
        if statement.strip():
            yield statement.strip()


ROLES = ("engineer", "analyst", "auditor", "analyst_es")


def apply_governance(
    spark: SparkSession, catalog: str, principals: dict[str, str], sql_dir: Path
) -> None:
    """Run every SQL file in ``sql_dir``; ``principals`` maps each of ``ROLES`` to its ID."""
    # Every value goes into SQL text, so only accept their exact shapes.
    if not _CATALOG.fullmatch(catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")
    if set(principals) != set(ROLES):
        raise ValueError(f"principals must be exactly {ROLES}, got {sorted(principals)}")
    for role, principal in principals.items():
        if not _APPLICATION_ID.fullmatch(principal):
            raise ValueError(f"{role}: not an application ID: {principal!r}")
    files = sorted(sql_dir.glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"no governance SQL in {sql_dir}")
    for file in files:
        for statement in statements(file.read_text(), catalog=catalog, **principals):
            print(f"{file.name}: {statement.splitlines()[0]}")
            spark.sql(statement)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    for role in ROLES:
        flag = role.replace("_", "-")
        parser.add_argument(f"--{flag}", required=True, help=f"gridprice-{flag}'s application ID")
    args = parser.parse_args()
    principals = {role: getattr(args, role) for role in ROLES}
    apply_governance(_spark(), args.catalog, principals, SQL_DIR)


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
