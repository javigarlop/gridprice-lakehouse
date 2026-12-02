"""Gold consumption cost, as a materialized view over Silver.

A materialized view, like Silver: a corrected reading, price or tariff version can change the
cost of any past MTU, so each update recomputes Gold from Silver. On Databricks, serverless can
refresh it incrementally; the twin recomputes it.

**Liquid Clustering** on ``local_date`` and ``customer_id``: the marts read one customer's month
(bills) or every customer's day (completeness), and clustering keeps those rows in few files.
Clustering keys can change later without rewriting the table, which partitioning can't.
Databricks only: open-source ``spark-pipelines`` can't create a clustered Delta table
(``gridprice.platform.clustering``).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from gridprice.gold.consumption_cost import consumption_cost as build_consumption_cost
from gridprice.platform.clustering import cluster_by

spark = SparkSession.builder.getOrCreate()


@dp.materialized_view(
    name="gold.consumption_cost",
    comment="Energy cost of each 15-minute reading: one row per Silver reading, with the "
    "customer, tariff version and unit price in force at that MTU; energy_cost_eur is NULL "
    "when cost_status isn't ok (no standing charge: see the billing mart)",
    table_properties={
        "quality": "gold",
        # mtu_start_local is TIMESTAMP_NTZ; Databricks needs the feature enabled on purpose
        # (gridprice.pipelines.silver.prices).
        "delta.feature.timestampNtz": "supported",
    },
    cluster_by=cluster_by(spark, ["local_date", "customer_id"]),
)
def consumption_cost() -> DataFrame:
    return build_consumption_cost(
        spark.read.table("silver.readings"),
        spark.read.table("silver.meters"),
        spark.read.table("silver.customers"),
        spark.read.table("silver.tariffs"),
        spark.read.table("silver.prices"),
    )
