"""Measure the newest delivery's readings quarantine share, for the job's Gold condition.

Runs in the ingest job after the Bronze and Silver update and before the ``gold_allowed``
condition task. It publishes the share as the task value ``quarantine_pct``; the condition
compares it with the bundle variable ``quarantine_max_pct`` and skips the Gold update when it is
higher, so a broken delivery doesn't reach the cost table. Gold then keeps the previous run's
rows until the cause is fixed (RUNBOOK.md, "Quarantine spike"). The task itself never fails on a
high share: deciding is the condition task's job, and the run shows Gold as skipped.

The logic is in ``gridprice.silver.quarantine_gate``; this file is the Databricks entry point.

Run locally against dev with Databricks Connect (prints the share; no task value is set):
    DATABRICKS_CONFIG_PROFILE=gridprice DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
        uv run python src/gridprice/jobs/quarantine_gate.py --catalog gridprice_dev
"""

import argparse
import os
import re
import sys
from pathlib import Path
from typing import Any

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

# Serverless runs the file with exec(compile(...)), which defines no __file__ (see pii_vault).
_script = globals().get("__file__") or sys.argv[0]
sys.path.insert(0, str(Path(_script).resolve().parents[2]))

from gridprice.silver.quarantine_gate import (  # noqa: E402
    QuarantineShare,
    newest_delivery_share,
)

TASK_VALUE = "quarantine_pct"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"\w+", args.catalog):
        parser.error(f"--catalog {args.catalog!r} is not a plain catalog name")
    spark = _spark()
    share = newest_delivery_share(
        spark.read.table(f"{args.catalog}.silver.readings"),
        spark.read.table(f"{args.catalog}.silver.readings_quarantine"),
    )
    print(describe(share))
    publish(share, _dbutils())


def describe(share: QuarantineShare) -> str:
    if share.delivery_day is None:
        return "no readings in Silver yet: quarantine share 0%"
    return (
        f"delivery day {share.delivery_day}: {share.quarantined:,} of "
        f"{share.passed + share.quarantined:,} readings quarantined ({share.pct}%)"
    )


def publish(share: QuarantineShare, dbutils: Any | None) -> None:
    """Set the task value the condition task reads; outside a job there is nowhere to set it."""
    if dbutils is None:
        print(f"not in a job: task value {TASK_VALUE}={share.pct} not set")
        return
    dbutils.jobs.taskValues.set(key=TASK_VALUE, value=share.pct)


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


def _dbutils() -> Any | None:  # pragma: no cover - only a Databricks job has task values
    # Locally, databricks.sdk.runtime also hands out a dbutils (a remote proxy), but it has no
    # task to set a value on; the runtime's variable tells a job apart from a laptop.
    if not os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return None
    from databricks.sdk.runtime import dbutils  # noqa: PLC0415

    return dbutils


if __name__ == "__main__":
    main()
