"""Erasure on the twin: purge by rebuilding, then check every data file on disk (ADR 0013).

Unity Catalog OSS 0.7 blocks ``REORG TABLE … APPLY (PURGE)`` and ``VACUUM`` on its
catalog-managed tables (``DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION``), and a ``DROP
TABLE`` leaves the files on disk. The twin's Silver and Gold also keep every refresh as a
version that time travel reads. So after ``gridprice.erasure.flow.erase`` (``DELETE`` and the
landing files rewritten), the twin drops every table that holds or held the person, deletes
their folders and the pipeline checkpoints, and ``pipeline_job`` rebuilds everything from the
cleaned landing files. Old versions go with the folders, so there is nothing left to vacuum.

Runs inside the twin's dagster-code container, which mounts the warehouse at /twin/warehouse.
"""

import re
import shutil
from collections.abc import Callable, Iterable
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from gridprice.erasure.tables import checked_ids

WAREHOUSE = Path("/twin/warehouse")
# Where UC OSS puts managed tables, one folder per table ID (server.properties storage-root).
TABLES_ROOT = WAREHOUSE / "_managed" / "__unitystorage" / "tables"
# spark-pipelines' storage: the streaming checkpoints record which landing files Bronze read.
PIPELINE_STORAGE = WAREHOUSE / "_pipelines"
# Everything here is rebuilt from landing by pipeline_job: the pipeline, the vault and dbt.
REBUILT_SCHEMAS = ("bronze", "silver", "gold", "marts")
REBUILT_TABLES = ("pii.customer_vault",)
# Kept: they name the customer on purpose (the request, the audit trail, the vault's skip list).
KEPT_TABLES = ("pii.erasure_requests", "pii.erasure_audit", "pii.erased_customers")
_STATEMENT_END = re.compile(r";\s*$", re.MULTILINE)


def ensure_tables(spark: SparkSession, catalog: str, sql_file: Path) -> None:
    """Create the request queue and audit log from Databricks' own DDL, as Delta tables.

    The file has no ``USING DELTA`` (Databricks' default); the twin's Spark defaults to Parquet,
    which UC OSS refuses for managed tables, so the session default is switched for the DDL.
    """
    text = sql_file.read_text().replace("${catalog}", catalog)
    lines = [line for line in text.splitlines() if not line.lstrip().startswith("--")]
    previous = spark.conf.get("spark.sql.sources.default") or "parquet"
    spark.conf.set("spark.sql.sources.default", "delta")
    try:
        for statement in _STATEMENT_END.split("\n".join(lines)):
            if statement.strip():
                spark.sql(statement)
    finally:
        spark.conf.set("spark.sql.sources.default", previous)


def location(spark: SparkSession, table: str) -> Path:
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if detail is None:
        raise ValueError(f"{table}: DESCRIBE DETAIL returned nothing")
    return Path(unquote(urlparse(detail["location"]).path))


def rebuilt_tables(spark: SparkSession, catalog: str) -> list[str]:
    """Every table the rebuild drops: all of Bronze, Silver, Gold and the marts, and the vault."""
    tables = [
        f"{catalog}.{schema}.{row.tableName}"
        for schema in REBUILT_SCHEMAS
        if spark.catalog.databaseExists(f"{catalog}.{schema}")
        for row in spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
        if not row.isTemporary
    ]
    tables += [
        f"{catalog}.{table}"
        for table in REBUILT_TABLES
        if spark.catalog.tableExists(f"{catalog}.{table}")
    ]
    return sorted(tables)


def _data_files(folder: Path) -> list[Path]:
    return [p for p in folder.rglob("*.parquet") if "_delta_log" not in p.parts]


def drop_for_rebuild(
    spark: SparkSession,
    catalog: str,
    live_table_ids: Callable[[], Iterable[str]],
    tables_root: Path = TABLES_ROOT,
    pipeline_storage: Path = PIPELINE_STORAGE,
) -> dict[str, int]:
    """Drop the rebuilt tables and delete their files, checkpoints and orphan folders.

    ``live_table_ids()``: the IDs of every table UC OSS still has, in every catalog, read after
    the drops; a folder in ``tables_root`` that none of them owns is left over from an earlier
    drop and may still hold the person. Returns the data files deleted per table, plus
    ``orphan folders``.
    """
    deleted: dict[str, int] = {}
    for table in rebuilt_tables(spark, catalog):
        folder = location(spark, table)
        spark.sql(f"DROP TABLE {table}")
        deleted[table.removeprefix(f"{catalog}.")] = len(_data_files(folder))
        shutil.rmtree(folder, ignore_errors=True)
    # Without its checkpoints, Bronze reads every landing file again into the new tables.
    for storage in sorted(pipeline_storage.glob("*")):
        shutil.rmtree(storage, ignore_errors=True)
    live = set(live_table_ids())
    orphans = [folder for folder in sorted(tables_root.glob("*")) if folder.name not in live]
    for folder in orphans:
        shutil.rmtree(folder, ignore_errors=True)
    deleted["orphan folders"] = len(orphans)
    return deleted


def files_holding(
    customers: Iterable[str], meters: Iterable[str], skip: Iterable[Path], root: Path = TABLES_ROOT
) -> int:
    """Data files under ``root`` (outside the ``skip`` folders) holding any of these IDs.

    Read raw, deletion vectors ignored: what is on disk, current version or not. Every string
    column is checked, because with column mapping the files name columns ``col-<uuid>``.
    Files are read in batches of ``BATCH_ROWS``: a 40 MB readings file read whole, next to the
    Spark driver, went over the container's memory limit (OOM-killed, 2026-12-07).
    """
    ids = pa.array(checked_ids([*customers, *meters]), pa.string())
    skipped = {folder.resolve() for folder in skip}
    return sum(
        1
        for file in _data_files(root)
        if not any(folder in file.resolve().parents for folder in skipped) and _holds(file, ids)
    )


BATCH_ROWS = 65_536


def _holds(file: Path, ids: pa.Array) -> bool:
    parquet = pq.ParquetFile(file)
    strings = [
        f.name
        for f in parquet.schema_arrow
        if pa.types.is_string(f.type) or pa.types.is_large_string(f.type)
    ]
    if not strings:
        return False
    return any(
        pc.any(pc.is_in(batch.column(name), ids)).as_py()
        for batch in parquet.iter_batches(batch_size=BATCH_ROWS, columns=strings)
        for name in strings
    )
