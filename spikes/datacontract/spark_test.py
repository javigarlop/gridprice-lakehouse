"""Spike 4: test the contract through the twin's Spark session, reading via Unity Catalog OSS.

DuckDB can't read catalog-managed Delta tables by path, so this runs datacontract as a library
on a Spark session (server twin_spark), which reads the managed table through UC. Runs in a
one-off dagster-code container with datacontract-cli[dataframe] installed (make
spike-datacontract).
"""

import sys

from datacontract.data_contract import DataContract
from pyspark.sql import SparkSession

CONTRACT = "/opt/spike/bronze_prices.odcs.yaml"


def main() -> None:
    spark = SparkSession.builder.appName("spike-datacontract-spark").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    run = DataContract(data_contract_file=CONTRACT, server="twin_spark", spark=spark).test()
    spark.stop()
    for check in run.checks:
        if check.result != "passed":
            print(f"{check.result}: {check.name}: {check.reason}")
    passed = sum(check.result == "passed" for check in run.checks)
    print(f"twin_spark: {run.result}, {passed} of {len(run.checks)} checks passed")
    sys.exit(0 if run.result == "passed" else 1)


if __name__ == "__main__":
    main()
