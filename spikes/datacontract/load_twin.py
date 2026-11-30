"""Spike 4: load local landing/prices files into two twin Delta tables (make spike-datacontract).

- gridprice_twin.spike_datacontract.prices: a Unity Catalog managed table, like the ones
  spark-pipelines creates. Not bronze.prices: the twin's Bronze pipeline owns that one, and this
  script drops and recreates its table. Linked from
  .twin/warehouse/_spike_datacontract/prices_managed, because its folder name is a UUID and the
  contract needs a fixed path.
- .twin/warehouse/gridprice_twin/spike_datacontract/prices_external: the same rows, written by
  plain Delta to a path, not registered in UC.

Columns as in Databricks Bronze (src/gridprice/pipelines/bronze/prices.py), minus the ones the
contract doesn't cover.
"""

import json
import os
import shutil
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from twin_uc import CATALOG, ensure_schema

LANDING = "/opt/landing/prices"
MANAGED = f"{CATALOG}.spike_datacontract.prices"
EXTERNAL = f"/twin/warehouse/{CATALOG}/spike_datacontract/prices_external"
LINK = Path("/twin/warehouse/_spike_datacontract/prices_managed")


def protocol(table_dir: str) -> dict[str, object]:
    """The protocol action of a Delta table's first commit: its reader and writer features."""
    first = Path(table_dir) / "_delta_log" / "00000000000000000000.json"
    for line in first.read_text().splitlines():
        action = json.loads(line)
        if "protocol" in action:
            return dict(action["protocol"])
    return {}


def main() -> None:
    ensure_schema("spike_datacontract", "Spike 4: data contract tests")
    spark = SparkSession.builder.appName("spike-datacontract-load").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    rows = spark.read.parquet(f"{LANDING}/*/*.parquet").select(
        "bidding_zone",
        "delivery_date",
        "mtu_start_utc",
        "mtu_minutes",
        "price_eur_mwh",
        "fetched_at_utc",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )

    spark.sql(f"DROP TABLE IF EXISTS {MANAGED}")
    rows.writeTo(MANAGED).using("delta").create()
    location = spark.sql(f"DESCRIBE DETAIL {MANAGED}").first()["location"]  # type: ignore[index]
    managed_dir = location.removeprefix("file:").removeprefix("//")

    shutil.rmtree(EXTERNAL, ignore_errors=True)
    rows.write.format("delta").save(EXTERNAL)
    count = spark.read.format("delta").load(EXTERNAL).count()
    spark.stop()

    LINK.parent.mkdir(parents=True, exist_ok=True)
    LINK.unlink(missing_ok=True)
    # Relative, so the link works on the laptop (.twin/warehouse/...) and in containers.
    LINK.symlink_to(os.path.relpath(managed_dir, LINK.parent))

    print(f"rows: {count}")
    print(f"managed  {MANAGED} at {managed_dir}: {protocol(managed_dir)}")
    print(f"external {EXTERNAL}: {protocol(EXTERNAL)}")


if __name__ == "__main__":
    main()
