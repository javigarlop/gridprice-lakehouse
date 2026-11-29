"""Spike 2 helper, run in the dagster-code container (make spike-auto-cdc).

python check.py reset      drop the target table, checkpoints and landing files
python check.py scd2       show that the open-source API rejects stored_as_scd_type=2
python check.py expect N   compare the table with the expected state after batch N
"""

import shutil
import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.errors import PySparkTypeError
from pyspark.sql import SparkSession
from twin_uc import CATALOG, ensure_schema

SCHEMA = "spike_auto_cdc"
TABLE = f"{CATALOG}.{SCHEMA}.tariffs_scd1"
STORAGE = "/twin/warehouse/_pipelines/spike_auto_cdc"
LANDING = "/twin/landing/spike_auto_cdc"

# tariff_id -> price after each batch (see events/). Batch 2: T1's seq-1 event is older than
# its seq-2 state, so it's ignored; T3 is deleted. Batch 3: a late upsert for T3 (seq 1) is
# older than its delete (seq 2), so T3 must stay deleted.
EXPECTED = {
    1: {"T1": 0.22, "T2": 0.25, "T3": 0.30},
    2: {"T1": 0.22, "T2": 0.27, "T4": 0.18},
    3: {"T1": 0.22, "T2": 0.27, "T4": 0.18},
}


def spark_session() -> SparkSession:
    session = SparkSession.builder.appName("spike-auto-cdc-check").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def reset() -> None:
    ensure_schema(SCHEMA, "Spike 2: AUTO CDC on UC OSS")
    spark = spark_session()
    tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()
    for row in tables:
        name = f"{CATALOG}.{SCHEMA}.{row['tableName']}"
        location = spark.sql(f"DESCRIBE DETAIL {name}").first()
        spark.sql(f"DROP TABLE {name}")
        # External tables keep their files after DROP (see smoke.py); delete them too.
        if location and location["location"].startswith("file:"):
            shutil.rmtree(location["location"].removeprefix("file:"), ignore_errors=True)
        print("dropped", name)
    spark.stop()
    for path in (STORAGE, LANDING):
        shutil.rmtree(path, ignore_errors=True)
    # The pipeline's stream checks at definition time that its source folder exists.
    Path(LANDING).mkdir(parents=True)
    print("reset done")


def scd2() -> None:
    try:
        dp.create_auto_cdc_flow(
            target="t", source="s", keys=["k"], sequence_by="seq", stored_as_scd_type=2
        )
    except PySparkTypeError as error:
        print("SCD2 REJECTED (as expected):", error.getCondition(), error.getMessageParameters())
        return
    print("SCD2 ACCEPTED: the open-source API changed; rerun the spike")
    sys.exit(1)


def expect(batch: int) -> None:
    spark = spark_session()
    rows = spark.table(TABLE).orderBy("tariff_id").collect()
    spark.stop()
    actual = {r["tariff_id"]: r["price_eur_kwh"] for r in rows}
    print(f"after batch {batch}: {actual}")
    print(f"columns: {list(rows[0].asDict()) if rows else []}")
    if actual == EXPECTED[batch]:
        print(f"BATCH {batch} PASSED")
        return
    print(f"BATCH {batch} FAILED, expected {EXPECTED[batch]}")
    sys.exit(1)


if __name__ == "__main__":
    command = sys.argv[1]
    if command == "reset":
        reset()
    elif command == "scd2":
        scd2()
    else:
        expect(int(sys.argv[2]))
