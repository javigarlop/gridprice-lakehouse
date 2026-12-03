"""The PII vault's source rows: newest snapshot per customer, erased customers left out."""

from datetime import UTC, date, datetime

import pytest

pytest.importorskip("chispa")

from chispa import assert_df_equality  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from gridprice.pii.vault import VAULT_COLUMNS, vault_rows  # noqa: E402

pytestmark = pytest.mark.spark

D1, D2 = date(2026, 11, 1), date(2026, 11, 2)
LOADED = datetime(2026, 11, 3, 6, 0, tzinfo=UTC)
RELOADED = datetime(2026, 11, 4, 6, 0, tzinfo=UTC)
CUSTOMERS = "customer_id string, first_name string, last_name string, email string, phone_number string, date_of_birth date, street_address string, postcode string, city string, iban string, country_code string, tariff_id string, snapshot_date date, _source_file string, _ingested_at timestamp"  # noqa: E501
BORN = date(1980, 5, 17)


def customers(spark: SparkSession, *rows: tuple) -> DataFrame:
    """Rows of (customer_id, street_address, snapshot_date, _source_file, _ingested_at)."""
    return spark.createDataFrame(
        [
            (
                cid,
                "Ana",
                "López",
                "ana@example.com",
                "+34 600",
                BORN,
                street,
                "28001",
                "Madrid",
                "ES91 0000",
                "ES",
                "ES-FIXED",
                day,
                src,
                loaded,
            )
            for cid, street, day, src, loaded in rows
        ],
        CUSTOMERS,
    )


def erased(spark: SparkSession, *ids: str) -> DataFrame:
    return spark.createDataFrame([(i,) for i in ids], "customer_id string")


def expected(spark: SparkSession, *rows: tuple) -> DataFrame:
    return customers(spark, *rows).select(*VAULT_COLUMNS)


def test_keeps_the_newest_snapshot(spark: SparkSession) -> None:
    bronze = customers(
        spark,
        ("C1", "Old St 1", D1, "d1.parquet", LOADED),
        ("C1", "New St 2", D2, "d2.parquet", LOADED),
    )
    assert_df_equality(
        vault_rows(bronze, erased(spark)),
        expected(spark, ("C1", "New St 2", D2, "d2.parquet", LOADED)),
    )


def test_a_day_delivered_twice_keeps_the_newest_load(spark: SparkSession) -> None:
    bronze = customers(
        spark,
        ("C1", "First load", D2, "d2.parquet", LOADED),
        ("C1", "Redelivered", D2, "d2.parquet", RELOADED),
    )
    assert_df_equality(
        vault_rows(bronze, erased(spark)),
        expected(spark, ("C1", "Redelivered", D2, "d2.parquet", RELOADED)),
    )


def test_a_customer_gone_from_the_newest_snapshot_stays(spark: SparkSession) -> None:
    bronze = customers(
        spark,
        ("C1", "Main St 1", D1, "d1.parquet", LOADED),
        ("C2", "Side St 2", D2, "d2.parquet", LOADED),
    )
    assert_df_equality(
        vault_rows(bronze, erased(spark)),
        expected(
            spark,
            ("C1", "Main St 1", D1, "d1.parquet", LOADED),
            ("C2", "Side St 2", D2, "d2.parquet", LOADED),
        ),
        ignore_row_order=True,
    )


def test_erased_customers_are_never_reloaded(spark: SparkSession) -> None:
    bronze = customers(
        spark,
        ("C1", "Main St 1", D1, "d1.parquet", LOADED),
        ("C2", "Side St 2", D1, "d1.parquet", LOADED),
    )
    assert_df_equality(
        vault_rows(bronze, erased(spark, "C2")),
        expected(spark, ("C1", "Main St 1", D1, "d1.parquet", LOADED)),
    )
