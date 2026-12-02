"""The parts of the platform adapters and the COPY INTO job that don't need Spark to run."""

import sys
import types
from unittest.mock import MagicMock

import pyspark
import pytest

from gridprice.jobs.bronze_customers import copy_customers
from gridprice.platform.clustering import cluster_by
from gridprice.platform.expectations import checked_dataset
from gridprice.platform.landing import read_landing
from gridprice.rules import load_rules


def session(**conf: str) -> MagicMock:
    spark = MagicMock()
    spark.conf.get.side_effect = conf.__getitem__
    return spark


def test_unknown_platform_is_refused() -> None:
    spark = session(**{"gridprice.platform": "laptop", "gridprice.landing_path": "/x"})
    with pytest.raises(ValueError, match="must be one of"):
        read_landing(spark, "readings")


def test_clustering_keys_are_set_on_databricks_only() -> None:
    keys = ("local_date", "customer_id")
    assert cluster_by(session(**{"gridprice.platform": "databricks"}), keys) == list(keys)
    assert cluster_by(session(**{"gridprice.platform": "twin"}), keys) is None
    with pytest.raises(ValueError, match="must be one of"):
        cluster_by(session(**{"gridprice.platform": "laptop"}), keys)


@pytest.mark.parametrize("catalog", ["gridprice_dev; DROP TABLE x", "Gridprice", "", "1dev"])
def test_copy_into_refuses_catalog_names_that_are_not_plain(catalog: str) -> None:
    spark = MagicMock()
    with pytest.raises(ValueError, match="not a plain catalog name"):
        copy_customers(spark, catalog)
    spark.sql.assert_not_called()


def test_copy_into_creates_the_table_then_loads_from_the_catalogs_volume() -> None:
    spark = MagicMock()
    copy_customers(spark, "gridprice_dev")
    create, copy = (call.args[0] for call in spark.sql.call_args_list)
    assert "CREATE TABLE IF NOT EXISTS gridprice_dev.bronze.customers" in create
    assert "COPY INTO gridprice_dev.bronze.customers" in copy
    assert "FROM '/Volumes/gridprice_dev/landing/raw/customers/'" in copy


@pytest.fixture
def dp(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """A stand-in pyspark.pipelines that records the decorators applied.

    Locally, pyspark.pipelines is Databricks Connect's, which needs Databricks' dlt module.
    """
    module = types.ModuleType("pyspark.pipelines")
    module.applied = []  # type: ignore[attr-defined]

    def decorator(kind: str) -> object:
        def make(*args: object, **kwargs: object) -> object:
            def apply(function: object) -> object:
                module.applied.append((kind, args, kwargs, function))  # type: ignore[attr-defined]
                return function

            return apply

        return make

    for kind in ("temporary_view", "materialized_view", "expect_all"):
        setattr(module, kind, decorator(kind))
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", module)
    monkeypatch.setattr(pyspark, "pipelines", module, raising=False)
    return module


def define_checked(
    platform: str, table_properties: dict[str, str] | None = None
) -> list[tuple[str, tuple, dict, object]]:
    def dataset() -> None: ...

    spark = session(**{"gridprice.platform": platform})
    rules = load_rules("readings")
    checked_dataset(spark, "readings_checked", rules, "c", table_properties)(dataset)
    return sys.modules["pyspark.pipelines"].applied  # type: ignore[attr-defined,no-any-return]


@pytest.mark.usefixtures("dp")
def test_twin_checked_dataset_is_a_temporary_view_without_expectations() -> None:
    [(kind, _, kwargs, _)] = define_checked("twin")
    assert (kind, kwargs) == ("temporary_view", {"name": "readings_checked", "comment": "c"})


@pytest.mark.usefixtures("dp")
def test_databricks_checked_dataset_is_a_private_mv_with_every_rule_as_expectation() -> None:
    (expect, args, _, _), (stored, _, kwargs, _) = define_checked("databricks")
    rules = load_rules("readings")
    assert (expect, args) == ("expect_all", ({r.name: r.condition for r in rules},))
    assert stored == "materialized_view"
    assert kwargs == {
        "name": "readings_checked",
        "comment": "c",
        "private": True,
        "table_properties": {},
    }


@pytest.mark.usefixtures("dp")
def test_databricks_checked_dataset_gets_the_table_properties() -> None:
    properties = {"delta.feature.timestampNtz": "supported"}
    *_, (_, _, kwargs, _) = define_checked("databricks", properties)
    assert kwargs["table_properties"] == properties


@pytest.mark.usefixtures("dp")
def test_twin_checked_dataset_ignores_table_properties() -> None:
    [(_, _, kwargs, _)] = define_checked("twin", {"delta.feature.timestampNtz": "supported"})
    assert "table_properties" not in kwargs


def landing_session(platform: str) -> MagicMock:
    return session(**{"gridprice.platform": platform, "gridprice.landing_path": "/raw"})


def test_databricks_reads_with_auto_loader_and_partition_columns() -> None:
    spark = landing_session("databricks")
    read_landing(spark, "prices", partition_columns=["run"])
    stream = spark.readStream.format
    stream.assert_called_once_with("cloudFiles")
    options = stream.return_value.option
    options.assert_called_once_with("cloudFiles.format", "parquet")
    options.return_value.option.assert_called_once_with("cloudFiles.partitionColumns", "run")
    options.return_value.option.return_value.load.assert_called_once_with("/raw/prices/")


def test_twin_reads_recursively_and_takes_partitions_from_the_path() -> None:
    spark = landing_session("twin")
    read_landing(spark, "prices", partition_columns=["run"])
    spark.readStream.format.assert_called_once_with("parquet")
    reader = spark.readStream.format.return_value.option
    reader.assert_called_once_with("recursiveFileLookup", "true")
    files = reader.return_value.load
    files.assert_called_once_with("/raw/prices/")
    files.return_value.withColumn.assert_called_once()
    assert files.return_value.withColumn.call_args.args[0] == "run"


def test_copy_into_main_passes_the_catalog_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    from gridprice.jobs import bronze_customers  # noqa: PLC0415

    spark = MagicMock()
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(bronze_customers.DatabricksSession, "builder", builder)
    monkeypatch.setattr("sys.argv", ["bronze_customers.py", "--catalog", "gridprice_prod"])
    bronze_customers.main()
    assert "COPY INTO gridprice_prod.bronze.customers" in spark.sql.call_args.args[0]
