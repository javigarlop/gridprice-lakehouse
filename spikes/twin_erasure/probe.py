# ruff: noqa: S608 - SQL text holds fixed table names and the probe's own ID, no input
"""Phase 4 probe: can the twin erase a person the way Databricks does (ADR 0011)?

The Databricks erasure job relies on DELETE, REORG TABLE ... APPLY (PURGE) and, later, VACUUM.
Before building the twin's flow, check them on Unity Catalog OSS 0.7 with Delta 4.4.1, in a
throwaway schema ``spike_erasure``, on a managed table (catalogManaged, what the twin uses) and
on an external one (LOCATION, a path-based Delta table):

1. Does DELETE write a deletion vector, so the row stays in the data file?
2. Does REORG ... APPLY (PURGE) rewrite the file without the row?
3. Does time travel still reach the row after the purge?
4. Does VACUUM work, and does it end time travel to the row?
5. Does DROP TABLE delete a managed table's files?

Then, read-only, how the twin's real tables keep history: an MV from open-source spark-pipelines
may keep old versions (and so an erased person) where a Databricks MV doesn't.

Run in a one-off dagster-code container (make probe-twin-erasure), as the twin's admin.
"""

import os
import shutil
import traceback
from collections.abc import Callable
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from twin_uc import CATALOG, ensure_schema

SCHEMA = "spike_erasure"
MANAGED = f"{CATALOG}.{SCHEMA}.people"
EXTERNAL = f"{CATALOG}.{SCHEMA}.people_external"
EXTERNAL_PATH = Path("/twin/warehouse/spike_erasure/people_external")
PERSON = "P0002"
REAL_TABLES = (
    "pii.customer_vault",
    "bronze.customers",
    "bronze.readings",
    "silver.customers",
    "silver.readings",
    "gold.consumption_cost",
    "marts.monthly_bill",
    "marts.customers_masked",
)


def attempt(label: str, action: Callable[[], object]) -> object:
    """Run one step; print its result or its error, and carry on either way."""
    try:
        result = action()
    except Exception as error:  # noqa: BLE001 - a probe reports every failure
        message = str(error).strip().splitlines()[0][:400]
        print(f"  {label}: FAILED {type(error).__name__}: {message}")
        if os.environ.get("PROBE_TRACEBACK"):
            traceback.print_exc()
        return None
    print(f"  {label}: {result}")
    return result


def location(spark: SparkSession, table: str) -> Path:
    url = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return Path(unquote(urlparse(url).path))


def holds_person(path: Path | str) -> bool:
    """Whether a Parquet file holds the person's row, deletion vectors ignored.

    Read every column: with column mapping on, the file's column names are ``col-<uuid>``.
    """
    return any(PERSON in column.to_pylist() for column in pq.read_table(path).columns)


def files_on_disk(root: Path) -> tuple[int, int]:
    """(data files on disk holding the person, data files on disk)."""
    files = [p for p in root.rglob("*.parquet") if "_delta_log" not in p.parts]
    return sum(1 for p in files if holds_person(p)), len(files)


def current_files_holding(spark: SparkSession, table: str) -> int:
    """Data files of the current version that still hold the person's row, read raw."""
    rows = spark.table(table).select(F.input_file_name().alias("f")).distinct().collect()
    return sum(1 for row in rows if holds_person(unquote(urlparse(row.f).path)))


def last_operation(spark: SparkSession, table: str) -> str:
    row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    metrics = {k: v for k, v in (row["operationMetrics"] or {}).items() if v not in ("0", None)}
    return f"v{row['version']} {row['operation']} {metrics}"


def state(spark: SparkSession, table: str, root: Path, version: int) -> None:
    attempt("rows for the person now", lambda: spark.table(table).where(f"id = '{PERSON}'").count())
    attempt(
        f"rows for the person at v{version} (time travel)",
        lambda: (
            spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")
            .where(f"id = '{PERSON}'")
            .count()
        ),
    )
    attempt("current files holding the row, raw", lambda: current_files_holding(spark, table))
    attempt("(files on disk holding it, files on disk)", lambda: files_on_disk(root))


def steps(spark: SparkSession, table: str, create: str) -> Path:
    """Create the table with 1,000 people in one file, then DELETE, REORG and VACUUM one."""
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(create)
    people = spark.range(1, 1001).select(
        F.format_string("P%04d", "id").alias("id"), F.format_string("Name %d", "id").alias("name")
    )
    people.coalesce(1).writeTo(table).append()
    root = location(spark, table)
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    print("  location:", root)
    print("  features:", sorted(k.split(".")[-1] for k in props if k.startswith("delta.feature.")))
    print("  deletion vectors on:", props.get("delta.enableDeletionVectors", "false"))
    print("  ", last_operation(spark, table))
    version = int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])
    state(spark, table, root, version)

    print("\n 1. DELETE")
    attempt("DELETE", lambda: spark.sql(f"DELETE FROM {table} WHERE id = '{PERSON}'").collect())
    print("  ", last_operation(spark, table))
    state(spark, table, root, version)

    print("\n 2-3. REORG TABLE ... APPLY (PURGE), then time travel")
    attempt("REORG", lambda: spark.sql(f"REORG TABLE {table} APPLY (PURGE)").collect())
    print("  ", last_operation(spark, table))
    state(spark, table, root, version)

    print("\n 4. VACUUM")
    attempt("VACUUM (default 7-day retention)", lambda: spark.sql(f"VACUUM {table}").collect())
    attempt("(files on disk holding it, files on disk)", lambda: files_on_disk(root))
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    attempt(
        "VACUUM RETAIN 0 HOURS (check off)",
        lambda: spark.sql(f"VACUUM {table} RETAIN 0 HOURS").collect(),
    )
    spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")
    print("  ", last_operation(spark, table))
    state(spark, table, root, version)
    return root


def managed_table(spark: SparkSession) -> None:
    print("\n=== A managed table:", MANAGED)
    root = steps(spark, MANAGED, f"CREATE TABLE {MANAGED} (id STRING, name STRING) USING DELTA")
    print("\n 5. DROP TABLE")
    attempt("DROP", lambda: spark.sql(f"DROP TABLE {MANAGED}").collect())
    attempt("folder still there", root.exists)
    attempt("(files on disk holding it, files on disk)", lambda: files_on_disk(root))


def external_table(spark: SparkSession) -> None:
    print("\n=== An external table:", EXTERNAL)
    shutil.rmtree(EXTERNAL_PATH, ignore_errors=True)
    steps(
        spark,
        EXTERNAL,
        f"CREATE TABLE {EXTERNAL} (id STRING, name STRING) USING DELTA "
        f"LOCATION 'file://{EXTERNAL_PATH}' "
        "TBLPROPERTIES (delta.enableDeletionVectors = true)",
    )
    spark.sql(f"DROP TABLE {EXTERNAL}")
    shutil.rmtree(EXTERNAL_PATH, ignore_errors=True)


def real_tables(spark: SparkSession) -> None:
    print("\n=== The twin's tables (read-only)")
    for short in REAL_TABLES:
        name = f"{CATALOG}.{short}"
        print(f"\n{name}")
        attempt(
            "type",
            lambda name=name: next(
                r.data_type
                for r in spark.sql(f"DESCRIBE TABLE EXTENDED {name}").collect()
                if r.col_name == "Type"
            ),
        )
        attempt(
            "format, files",
            lambda name=name: tuple(
                spark.sql(f"DESCRIBE DETAIL {name}").select("format", "numFiles").first()
            ),
        )
        history = spark.sql(f"DESCRIBE HISTORY {name}").collect()
        latest = max(r.version for r in history)
        print(f"  versions: {len(history)}, latest v{latest}")
        print("  operations:", sorted({r.operation for r in history}))
        attempt(
            "rows now",
            lambda name=name: spark.table(name).count(),
        )
        attempt(
            f"rows at v{latest - 1} (time travel to the previous version)",
            lambda name=name, latest=latest: spark.sql(
                f"SELECT count(*) FROM {name} VERSION AS OF {latest - 1}"
            ).first()[0],
        )


def main() -> None:
    ensure_schema(SCHEMA, "Phase 4 probe: DELETE, REORG PURGE and VACUUM on UC OSS")
    spark = SparkSession.builder.appName("probe-twin-erasure").getOrCreate()
    try:
        managed_table(spark)
        external_table(spark)
        real_tables(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
