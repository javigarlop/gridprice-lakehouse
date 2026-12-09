"""GDPR erasure on Databricks: the erasure job's ``erase`` and ``verify`` tasks (ADR 0011).

A row in ``pii.erasure_requests`` starts the job (a table update trigger): ``--step erase``,
then a pipeline update that recomputes Silver and Gold from the cleaned Bronze tables, then
``--step verify``. The steps are in ``gridprice.erasure.flow``, shared with the twin; here they
purge with ``REORG TABLE … APPLY (PURGE)`` after each ``DELETE``. Old table versions keep the
person until ``--step vacuum``, a task of the daily ingest job, runs ``VACUUM`` once the
retention window has passed (ADR 0016).

Runs as a job task only: the landing files are read through /Volumes.
"""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from databricks.connect import DatabricksSession
from pyspark.sql import SparkSession

# Serverless runs the file with exec(compile(...)), which defines no __file__ (see pii_vault).
_script = globals().get("__file__") or sys.argv[0]
sys.path.insert(0, str(Path(_script).resolve().parents[2]))

from gridprice.erasure.flow import erase, vacuum, verify  # noqa: E402


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--step", required=True, choices=["erase", "verify", "vacuum"])
    args = parser.parse_args(argv)
    spark, landing_root = _spark(), Path(f"/Volumes/{args.catalog}/landing/raw")
    if args.step == "erase":
        erase(spark, args.catalog, landing_root, purge=True)
    elif args.step == "vacuum":
        vacuum(spark, args.catalog)
    else:
        verify(spark, args.catalog, landing_root)


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
