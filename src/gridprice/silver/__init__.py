"""Silver transformations as plain DataFrame functions, so they can be unit-tested with chispa.

The pipeline files in ``gridprice.pipelines.silver`` only wire these to datasets.
"""

from pyspark.sql import DataFrame


def without(df: DataFrame, *columns: str) -> DataFrame:
    """``df`` minus ``columns``: ``DataFrame.drop`` that pipelines can register.

    Open-source ``spark-pipelines`` 4.2 resolves a ``drop()`` while it registers the flow, before
    the datasets it reads exist, and fails with TABLE_OR_VIEW_NOT_FOUND (checked 2026-12-01; a
    fresh twin fails on its first run). ``* EXCEPT`` is resolved later, with the rest of the
    query, and Databricks SQL supports it too.
    """
    return df.selectExpr(f"* EXCEPT ({', '.join(f'`{column}`' for column in columns)})")
