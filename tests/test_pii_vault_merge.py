"""The PII vault's SQL and the Databricks job, without Spark (vault rows are in tests/spark)."""

from unittest.mock import MagicMock

import pytest

from gridprice.jobs import pii_vault as job
from gridprice.pii import vault


@pytest.fixture
def rows(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Stand-in for vault_rows, which needs a real Spark session."""
    fake = MagicMock()
    monkeypatch.setattr(vault, "vault_rows", fake)
    return fake


@pytest.mark.parametrize("catalog", ["gridprice_dev; DROP TABLE x", "Gridprice", "", "1dev"])
@pytest.mark.usefixtures("rows")
def test_refuses_catalog_names_that_are_not_plain(catalog: str) -> None:
    spark = MagicMock()
    with pytest.raises(ValueError, match="not a plain catalog name"):
        vault.refresh_vault(spark, catalog)
    spark.sql.assert_not_called()


def test_creates_both_tables_then_merges_from_bronze_minus_erased(rows: MagicMock) -> None:
    spark = MagicMock()
    spark.sql.return_value.first.return_value.asDict.return_value = {"num_inserted_rows": 3}
    counts = vault.refresh_vault(spark, "gridprice_twin")
    erased, table, merge = (call.args[0] for call in spark.sql.call_args_list)
    assert "CREATE TABLE IF NOT EXISTS gridprice_twin.pii.erased_customers" in erased
    assert "CREATE TABLE IF NOT EXISTS gridprice_twin.pii.customer_vault" in table
    assert "MERGE INTO gridprice_twin.pii.customer_vault" in merge
    tables = [call.args[0] for call in spark.table.call_args_list]
    assert tables == ["gridprice_twin.bronze.customers", "gridprice_twin.pii.erased_customers"]
    rows.return_value.createOrReplaceTempView.assert_called_once_with(vault.SOURCE_VIEW)
    assert counts == {"num_inserted_rows": 3}


def test_merge_never_deletes_and_rewrites_a_row_only_when_newer_and_changed() -> None:
    merge = vault.merge_statement("gridprice_prod")
    assert "DELETE" not in merge
    assert "WHEN MATCHED AND s.snapshot_date > t.snapshot_date AND (" in merge
    # Every PII column, compared NULL-safe; the key never is.
    for column in vault.PII:
        assert f"NOT (t.{column} <=> s.{column})" in merge
    assert "t.customer_id <=> s.customer_id" not in merge
    assert "WHEN NOT MATCHED" in merge


def test_job_passes_the_catalog_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    refresh = MagicMock(return_value={})
    monkeypatch.setattr(job, "refresh_vault", refresh)
    spark = MagicMock()
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(job.DatabricksSession, "builder", builder)
    monkeypatch.setattr("sys.argv", ["pii_vault.py", "--catalog", "gridprice_prod"])
    job.main()
    refresh.assert_called_once_with(spark, "gridprice_prod")
