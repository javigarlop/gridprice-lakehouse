"""Daily snapshots to Silver: one row per entity and snapshot, then a change history (SCD2).

Tariffs, customers and meters land as full snapshots, one file per delivery day, and Bronze keeps
every one of them. Silver builds the history from Bronze on each update, with window functions
("gaps and islands"), instead of recording changes as they arrive (AUTO CDC on Databricks, dbt
snapshots): the result is the same on both targets, and a rebuild from Bronze gives the same
history, including the days loaded before Silver existed.
"""

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window, WindowSpec
from pyspark.sql import functions as F

from gridprice.silver import without

SNAPSHOT = "snapshot_date"


def _first_rows(df: DataFrame, window: WindowSpec) -> DataFrame:
    """The first row of each window partition, in the window's order."""
    ranked = df.withColumn("_rank", F.row_number().over(window))
    return without(ranked.where(F.col("_rank") == 1), "_rank")


def one_row_per_snapshot(snapshots: DataFrame, key: Sequence[str]) -> DataFrame:
    """One row per entity and snapshot date: the newest load if a day was delivered twice.

    Loads at the same time tie-break on the source file path, so the result doesn't depend on
    the order Spark reads the rows in.
    """
    newest = Window.partitionBy(*key, SNAPSHOT).orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    return _first_rows(snapshots, newest)


def latest_snapshot(snapshots: DataFrame, key: Sequence[str]) -> DataFrame:
    """Each entity's row in the newest snapshot it appears in."""
    newest = Window.partitionBy(*key).orderBy(F.col(SNAPSHOT).desc())
    return _first_rows(snapshots, newest)


def versions(
    snapshots: DataFrame,
    key: Sequence[str],
    tracked: Sequence[str],
    valid_from: Column,
    first_valid_from: Column | None = None,
) -> DataFrame:
    """SCD2 history: one row per run of consecutive snapshots with the same ``tracked`` values.

    Expects one row per entity and snapshot (``one_row_per_snapshot``). A version starts at the
    first snapshot whose tracked values differ from the entity's previous snapshot, so a change
    and its reversal (A, B, A) are three versions. Columns not in ``key`` or ``tracked`` changing
    on their own don't start a version.

    - ``valid_from``: when the version took effect, evaluated on its first snapshot row. It is a
      business date from the data, not the snapshot date: a snapshot shows a change a day after
      it took effect at the earliest.
    - ``first_valid_from``: the same for each entity's first version, if it differs. Changes
      before an entity's first snapshot are invisible, so this is an assumption (see callers).
    - ``valid_to``: the next version's ``valid_from`` (exclusive), NULL for the last version.
    - ``is_current``: the last version, and the entity is in the newest snapshot of all. An
      entity missing from it has been deleted at the source.
    - ``first_snapshot`` and ``last_snapshot``: the snapshots the version was seen in.
    """
    by_key = Window.partitionBy(*key).orderBy(SNAPSHOT)
    up_to_now = by_key.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    # JSON, not a struct comparison: two NULLs compare equal, and a NULL that becomes a value
    # (or the other way round) is a change.
    state = F.to_json(F.struct(*tracked))
    starts = F.coalesce(F.lag("_state").over(by_key) != F.col("_state"), F.lit(True))
    first = valid_from if first_valid_from is None else first_valid_from
    # The newest snapshot of all: a window over the whole input, not an aggregate cross-joined
    # back, because spark-pipelines 4.2 on the twin can't resolve a pipeline dataset read twice in
    # one query (TABLE_OR_VIEW_NOT_FOUND, checked 2026-12-01). Snapshot tables are small
    # (thousands of rows a day), so one partition is fine. Before the filter below, which keeps
    # only each version's first row.
    everything = Window.partitionBy()
    marked = (
        snapshots.withColumn("_state", state)
        .withColumn("_starts", starts)
        .withColumn("_version", F.sum(F.col("_starts").cast("int")).over(up_to_now))
        .withColumn(
            "last_snapshot",
            F.max(SNAPSHOT).over(Window.partitionBy(*key, "_version")),
        )
        .withColumn("_newest_snapshot", F.max(SNAPSHOT).over(everything))
    )
    by_version = Window.partitionBy(*key).orderBy("_version")
    history = (
        marked.where(F.col("_starts"))
        .withColumn("valid_from", F.when(F.col("_version") == 1, first).otherwise(valid_from))
        .withColumn("valid_to", F.lead("valid_from").over(by_version))
        .withColumn(
            "is_current",
            F.col("valid_to").isNull() & (F.col("last_snapshot") == F.col("_newest_snapshot")),
        )
        .withColumnRenamed(SNAPSHOT, "first_snapshot")
    )
    return without(history, "_state", "_starts", "_version", "_newest_snapshot")
