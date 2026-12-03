"""Test every ODCS contract in this folder against the twin (make contracts-twin).

DuckDB can't read the twin's catalog-managed Delta tables by path, so datacontract runs as a
library on a Spark session, which reads the tables through Unity Catalog OSS (ADR 0005). Runs in
a one-off dagster-code container, whose image has datacontract-cli[dataframe].

Usage: python test_twin.py [contract.odcs.yaml ...]; no argument tests every contract here.
"""

import sys
from pathlib import Path

from datacontract.data_contract import DataContract
from pyspark.sql import SparkSession

HERE = Path(__file__).parent


def main(paths: list[str]) -> int:
    contracts = [Path(p) for p in paths] or sorted(HERE.glob("*.odcs.yaml"))
    spark = SparkSession.builder.appName("contracts-twin").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    failed = 0
    try:
        for contract in contracts:
            run = DataContract(data_contract_file=str(contract), server="twin", spark=spark).test()
            for check in run.checks:
                if check.result != "passed":
                    print(f"  {check.result}: {check.name}: {check.reason}")
            passed = sum(check.result == "passed" for check in run.checks)
            result = getattr(run.result, "value", run.result)
            print(f"{contract.name}: {result}, {passed} of {len(run.checks)} checks passed")
            failed += run.result != "passed"
    finally:
        spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
