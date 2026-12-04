"""Refresh the PII vault (``pii.customer_vault``) from Bronze customers, with MERGE.

Runs after ``bronze_customers`` in the ingest job. The logic is in ``gridprice.pii.vault``, shared
with the twin; this file is the Databricks entry point. ``MERGE`` adds new customers and updates a
customer whose PII changed in a newer snapshot; it never deletes. Erasure is the erasure job's
work: it deletes the row and lists the customer in ``pii.erased_customers``, which this task
skips (see ``gridprice.pii.vault``). An unchanged customer isn't rewritten, so a daily run
doesn't add a copy of every person's data to the table's history.

Run locally against dev with Databricks Connect:
    DATABRICKS_CONFIG_PROFILE=gridprice DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
        uv run python src/gridprice/jobs/pii_vault.py --catalog gridprice_dev
"""

import argparse
import sys
from pathlib import Path

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

# A spark_python_task gets only this file's folder on sys.path. The bundle syncs src/ to the
# workspace, so add it, as the pipeline's root_path does; a wheel would also install the
# package's dependencies (entsoe-py, Faker, pandera), which this task doesn't need.
# Serverless runs the file with exec(compile(...)), which defines no __file__ (NameError, found
# on dev 2026-12-03); the script's path is then sys.argv[0], as for `python <file>`.
_script = globals().get("__file__") or sys.argv[0]
sys.path.insert(0, str(Path(_script).resolve().parents[2]))

from gridprice.pii.vault import refresh_vault  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()
    print(refresh_vault(_spark(), args.catalog))


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
