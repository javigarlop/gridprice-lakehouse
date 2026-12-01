"""The checked dataset of a Silver table: every row with its ``_rejections``, plus expectations.

Rejected rows and their reasons come from ``gridprice.rules.spark.with_rejections`` on both
targets. On Databricks the rules are also Lakeflow expectations, in warn mode (``expect_all``,
not ``expect_all_or_drop``), on the dataset that still holds every row, so the pass/fail counts
per rule are the real ones.

The dataset type differs by target:

- **Databricks: a private materialized view** (stored, scoped to the pipeline, not published to
  Unity Catalog). A temporary view is computed once per downstream table, and its expectation
  metrics are reported once per reader (checked on dev 2026-11-30: the same counts on both Silver
  MVs). Stored, the dedupe, join and rules run once, and the metrics sit on this one dataset.
- **Twin: a temporary view.** Open-source Spark Declarative Pipelines (``pyspark.pipelines``
  4.2) has no expectations and no ``private`` option.
"""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, TypeVar

from pyspark.sql import SparkSession

from gridprice.rules import Rule

F = TypeVar("F", bound=Callable[..., Any])


def checked_dataset(
    spark: SparkSession,
    name: str,
    rules: Sequence[Rule],
    comment: str,
    table_properties: Mapping[str, str] | None = None,
) -> Callable[[F], None]:
    """Define ``name`` from the decorated function, as the target's checked dataset type.

    ``table_properties`` apply to the stored dataset on Databricks; a temporary view has none.
    """
    # Imported here: outside a pipeline (unit tests), Databricks Connect's pyspark.pipelines
    # needs Databricks' dlt module to import.
    from pyspark import pipelines as dp  # noqa: PLC0415

    if spark.conf.get("gridprice.platform") != "databricks":
        return dp.temporary_view(name=name, comment=comment)

    # Any: Databricks Connect's stubs type a decorator's result too narrowly to chain them.
    expectations: Any = dp.expect_all({rule.name: rule.condition for rule in rules})
    stored: Any = dp.materialized_view(
        name=name, comment=comment, private=True, table_properties=dict(table_properties or {})
    )

    def define(function: F) -> None:
        stored(expectations(function))

    return define
