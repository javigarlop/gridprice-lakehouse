"""The PII vault job's SQL, without Spark (the vault rows are tested in tests/spark)."""

from unittest.mock import MagicMock

import pytest

from gridprice.jobs import pii_vault


@pytest.fixture
def rows(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Stand-in for vault_rows, which needs a real Spark session."""
    fake = MagicMock()
    monkeypatch.setattr(pii_vault, "vault_rows", fake)
    return fake


@pytest.mark.parametrize("catalog", ["gridprice_dev; DROP TABLE x", "Gridprice", "", "1dev"])
@pytest.mark.usefixtures("rows")
def test_refuses_catalog_names_that_are_not_plain(catalog: str) -> None:
    spark = MagicMock()
    with pytest.raises(ValueError, match="not a plain catalog name"):
        pii_vault.refresh_vault(spark, catalog)
    spark.sql.assert_not_called()


def test_creates_both_tables_then_merges_from_bronze_minus_erased(rows: MagicMock) -> None:
    spark = MagicMock()
    pii_vault.refresh_vault(spark, "gridprice_dev")
    erased, vault, merge = (call.args[0] for call in spark.sql.call_args_list)
    assert "CREATE TABLE IF NOT EXISTS gridprice_dev.pii.erased_customers" in erased
    assert "CREATE TABLE IF NOT EXISTS gridprice_dev.pii.customer_vault" in vault
    assert "MERGE INTO gridprice_dev.pii.customer_vault" in merge
    tables = [call.args[0] for call in spark.table.call_args_list]
    assert tables == ["gridprice_dev.bronze.customers", "gridprice_dev.pii.erased_customers"]
    rows.return_value.createOrReplaceTempView.assert_called_once_with(pii_vault.SOURCE_VIEW)


def test_merge_never_deletes_and_rewrites_a_row_only_when_newer_and_changed() -> None:
    merge = pii_vault.merge_statement("gridprice_prod")
    assert "DELETE" not in merge
    assert "WHEN MATCHED AND s.snapshot_date > t.snapshot_date AND (" in merge
    # Every PII column, compared NULL-safe; the key never is.
    for column in pii_vault.PII:
        assert f"NOT (t.{column} <=> s.{column})" in merge
    assert "t.customer_id <=> s.customer_id" not in merge
    assert "WHEN NOT MATCHED" in merge


@pytest.mark.usefixtures("rows")
def test_main_passes_the_catalog_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = MagicMock()
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(pii_vault.DatabricksSession, "builder", builder)
    monkeypatch.setattr("sys.argv", ["pii_vault.py", "--catalog", "gridprice_prod"])
    pii_vault.main()
    assert "MERGE INTO gridprice_prod.pii.customer_vault" in spark.sql.call_args.args[0]
