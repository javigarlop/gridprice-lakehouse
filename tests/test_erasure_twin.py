"""The twin's purge by rebuild and its scan of the files on disk, without Spark (ADR 0013)."""

from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from gridprice.erasure import twin

CATALOG = "gridprice_twin"


def _table(root: Path, name: str, columns: dict[str, list[object]]) -> Path:
    """A table folder like UC OSS writes: data files in a subfolder, plus a _delta_log."""
    folder = root / name
    (folder / "ab").mkdir(parents=True)
    (folder / "_delta_log").mkdir()
    pq.write_table(pa.table(columns), folder / "ab" / "part-0.parquet")
    # Delta checkpoints are Parquet too, and hold IDs in their stats: never scanned.
    checkpoint = folder / "_delta_log" / "00.checkpoint.parquet"
    pq.write_table(pa.table({"stats": ["C000002"]}), checkpoint)
    return folder


def test_files_holding_finds_ids_in_any_string_column_and_skips_kept_tables(
    tmp_path: Path,
) -> None:
    # Column mapping: the files name columns col-<uuid>, not customer_id.
    _table(tmp_path, "bronze", {"col-1": ["C000001", "C000002"], "col-2": [1.0, 2.0]})
    _table(tmp_path, "readings", {"col-9": ["ES-000002-0"]})
    _table(tmp_path, "prices", {"col-3": ["ES", "NL"], "col-4": [1.0, 2.0]})
    _table(tmp_path, "numbers", {"col-5": [1, 2]})
    kept = _table(tmp_path, "audit", {"col-6": ["C000002"]})
    assert twin.files_holding(["C000002"], ["ES-000002-0"], [kept], root=tmp_path) == 2
    assert twin.files_holding(["C000003"], [], [kept], root=tmp_path) == 0


def test_files_holding_refuses_ids_that_are_not_ids(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not a customer or meter ID"):
        twin.files_holding(["C000002'"], [], [], root=tmp_path)


def _spark(tables: dict[str, Path]) -> MagicMock:
    """A session listing ``tables`` (schema.table -> folder) of the twin's catalog."""
    spark = MagicMock()
    schemas = {name.split(".")[0] for name in tables}
    spark.catalog.databaseExists.side_effect = lambda name: name.split(".")[1] in schemas
    spark.catalog.tableExists.side_effect = lambda name: name.removeprefix(f"{CATALOG}.") in tables

    def sql(statement: str) -> MagicMock:
        result = MagicMock()
        if statement.startswith("SHOW TABLES IN"):
            schema = statement.rsplit(".", maxsplit=1)[-1]
            result.collect.return_value = [
                Row(tableName=name.split(".")[1], isTemporary=False)
                for name in tables
                if name.split(".")[0] == schema
            ]
        elif statement.startswith("DESCRIBE DETAIL"):
            name = statement.rsplit(maxsplit=1)[-1].removeprefix(f"{CATALOG}.")
            result.first.return_value = {"location": f"file://{tables[name]}"}
        return result

    spark.sql.side_effect = sql
    return spark


def test_drop_for_rebuild_drops_and_deletes_the_rebuilt_tables_and_keeps_the_trail(
    tmp_path: Path,
) -> None:
    root = tmp_path / "tables"
    folders = {
        "bronze.customers": _table(root, "t1", {"c": ["C000002"]}),
        "silver.customers": _table(root, "t2", {"c": ["C000002"]}),
        "marts.customers_masked": _table(root, "t3", {"c": ["C000002"]}),
        "pii.customer_vault": _table(root, "t4", {"c": ["C000002"]}),
        "pii.erasure_audit": _table(root, "t5", {"c": ["C000002"]}),
        "smoke.delta_roundtrip": _table(root, "t6", {"c": ["x"]}),
    }
    orphan = _table(root, "t7", {"c": ["C000002"]})
    storage = tmp_path / "_pipelines"
    (storage / "gridprice" / "checkpoints").mkdir(parents=True)
    spark = _spark(folders)

    deleted = twin.drop_for_rebuild(
        spark, CATALOG, lambda: {"t5", "t6"}, tables_root=root, pipeline_storage=storage
    )

    dropped = [c.args[0] for c in spark.sql.call_args_list if c.args[0].startswith("DROP")]
    assert dropped == [
        f"DROP TABLE {CATALOG}.{t}"
        for t in (
            "bronze.customers",
            "marts.customers_masked",
            "pii.customer_vault",
            "silver.customers",
        )
    ]
    assert deleted == {
        "bronze.customers": 1,
        "marts.customers_masked": 1,
        "pii.customer_vault": 1,
        "silver.customers": 1,
        "orphan folders": 1,
    }
    assert sorted(p.name for p in root.iterdir()) == ["t5", "t6"]
    assert not orphan.exists()
    assert list(storage.iterdir()) == []


def test_ensure_tables_runs_each_statement_of_the_databricks_ddl_as_delta() -> None:
    spark = MagicMock()
    spark.conf.get.return_value = "parquet"
    sql_file = Path(__file__).parents[1] / "governance" / "databricks" / "erasure.sql"
    twin.ensure_tables(spark, CATALOG, sql_file)
    statements = [c.args[0].strip() for c in spark.sql.call_args_list]
    assert [s.split("(")[0].strip() for s in statements] == [
        f"CREATE TABLE IF NOT EXISTS {CATALOG}.pii.erasure_requests",
        f"CREATE TABLE IF NOT EXISTS {CATALOG}.pii.erasure_audit",
    ]
    assert all("${catalog}" not in s and "--" not in s for s in statements)
    assert spark.conf.set.call_args_list[0].args == ("spark.sql.sources.default", "delta")
    assert spark.conf.set.call_args_list[-1].args == ("spark.sql.sources.default", "parquet")
