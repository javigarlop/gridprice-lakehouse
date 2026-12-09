"""GDPR erasure steps shared by both targets: remove a customer everywhere, then prove it.

A row in ``pii.erasure_requests`` is a request. Two steps, with a recompute between them:

1. ``erase``: list the customer in ``pii.erased_customers`` first, so a vault refresh running at
   the same time can't bring them back. Publish the whole erased list to
   ``<landing>/control/erased_customers.txt``, which the synthetic delivery reads so it stops
   delivering those customers. ``DELETE`` their rows from the vault, Bronze, the bill mart and
   Elementary's row samples, and rewrite the landing files that hold them.
2. ``verify``: count their rows in every table and landing file. All zero writes a ``verified``
   audit row; anything left writes ``failed`` and raises, and the next run tries again (a
   request counts as pending until it is verified).
3. ``vacuum`` (Databricks only, daily, ADR 0016): once a verified request's ``erased`` row is
   older than the retention window, ``VACUUM`` each table rows were deleted from, so the old
   files that still hold the person are deleted too, then check with ``VACUUM … DRY RUN`` that no
   file past the window is left. Writes a ``vacuumed`` audit row with the files deleted per table.

Each step appends one row per request to ``pii.erasure_audit``, with the rows it deleted or
found per location.

The targets differ in how the deleted rows leave the files (ADR 0011, ADR 0013):

- **Databricks** (``gridprice.jobs.erasure``): ``REORG TABLE … APPLY (PURGE)`` after each
  ``DELETE`` (``purge=True``), a pipeline update in between, and the ``vacuum`` step 7 days later
  for the old table versions.
- **Twin** (``gridprice_orchestration.erasure``): Unity Catalog OSS blocks ``REORG`` and
  ``VACUUM`` on its catalog-managed tables, so ``purge=False``; the twin drops the tables,
  deletes their files and rebuilds them from the cleaned landing files
  (``gridprice.erasure.twin``), and ``verify`` also scans every data file on disk.
"""

import re
from collections.abc import Callable, Sequence
from pathlib import Path

from pyspark.sql import Row, SparkSession

from gridprice.erasure import landing
from gridprice.erasure.tables import LOCATIONS, Location, checked_ids, predicate

AUDIT_ROWS = "_erasure_audit_rows"
# delta.deletedFileRetentionDuration, Databricks' default (no table here changes it). VACUUM only
# deletes files removed longer ago than this, so the vacuum step waits as long after the purge.
RETENTION_HOURS = 168
_BY_CUSTOMER = Location("", "customer_id", erase=False)


def checked_catalog(catalog: str) -> str:
    # The catalog name goes into SQL text, so only accept plain identifiers.
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")
    return catalog


def pending(spark: SparkSession, catalog: str, *, erased: bool) -> list[Row]:
    """Requests not verified yet; with ``erased``, only those the erase step has handled."""
    erased_only = f"""
        AND EXISTS (SELECT 1 FROM {catalog}.pii.erasure_audit a
                    WHERE a.request_id = r.request_id AND a.step = 'erased')"""  # noqa: S608
    return spark.sql(f"""
        SELECT r.request_id, r.customer_id, r.requested_at
        FROM {catalog}.pii.erasure_requests AS r
        WHERE NOT EXISTS (SELECT 1 FROM {catalog}.pii.erasure_audit a
                          WHERE a.request_id = r.request_id AND a.step = 'verified')
        {erased_only if erased else ""}
        ORDER BY r.requested_at
    """).collect()  # noqa: S608 - catalog is checked by the caller


def meters_of(spark: SparkSession, catalog: str, customers: Sequence[str]) -> list[str]:
    """Every meter these customers ever had: Bronze and Silver, plus any earlier erase step's
    audit rows (on a rerun, Bronze no longer has them)."""
    where = predicate(_BY_CUSTOMER, customers, [])
    sources = [
        f"SELECT meter_id FROM {catalog}.{table} WHERE {where}"  # noqa: S608
        for table in ("bronze.meters", "silver.meters")
        if spark.catalog.tableExists(f"{catalog}.{table}")
    ]
    sources.append(
        f"SELECT explode(meter_ids) AS meter_id FROM {catalog}.pii.erasure_audit WHERE {where}"  # noqa: S608
    )
    return checked_ids(row.meter_id for row in spark.sql(" UNION ".join(sources)).collect())


def audit_rows(
    requests: Sequence[Row], step: str, meters: Sequence[str], counts: dict[str, int]
) -> list[tuple[object, ...]]:
    """One audit row per request: (request_id, customer_id, step, meter_ids, row_counts)."""
    return [(r.request_id, r.customer_id, step, list(meters), counts) for r in requests]


def audit(spark: SparkSession, catalog: str, rows: list[tuple[object, ...]]) -> None:
    """Append the rows to the audit log; the time and the identity come from the server."""
    schema = (
        "request_id STRING, customer_id STRING, step STRING, "
        "meter_ids ARRAY<STRING>, row_counts MAP<STRING, BIGINT>"
    )
    spark.createDataFrame(rows, schema).createOrReplaceTempView(AUDIT_ROWS)
    spark.sql(f"""
        INSERT INTO {catalog}.pii.erasure_audit
        SELECT request_id, customer_id, step, current_timestamp(), current_user(),
               meter_ids, row_counts
        FROM {AUDIT_ROWS}
    """)  # noqa: S608 - catalog is checked by the caller


def control_file(landing_root: Path) -> Path:
    """The erased list for the delivery: <landing>/control/, outside raw/ (no trigger)."""
    return landing_root.parent / "control" / "erased_customers.txt"


def _list_erased(spark: SparkSession, catalog: str, customers: Sequence[str]) -> None:
    spark.sql(f"""
        MERGE INTO {catalog}.pii.erased_customers AS t
        USING (
            SELECT customer_id, min(requested_at) AS requested_at
            FROM {catalog}.pii.erasure_requests
            WHERE {predicate(_BY_CUSTOMER, customers, [])}
            GROUP BY customer_id
        ) AS s
        ON t.customer_id = s.customer_id
        WHEN NOT MATCHED THEN INSERT (customer_id, requested_at, erased_at)
            VALUES (s.customer_id, s.requested_at, current_timestamp())
    """)  # noqa: S608 - catalog and IDs are checked


def erase(
    spark: SparkSession,
    catalog: str,
    landing_root: Path,
    *,
    purge: bool = True,
    keep_mtime: bool = False,
) -> list[str]:
    """Erase every pending request's customer; returns the customers erased (none: no-op).

    ``purge``: ``REORG … APPLY (PURGE)`` each table rows were deleted from (Databricks).
    ``keep_mtime``: rewritten landing files keep their modification time, so the twin's
    ``landing_sensor``, which watches it, doesn't start a run for them.
    """
    catalog = checked_catalog(catalog)
    requests = pending(spark, catalog, erased=False)
    customers = checked_ids(r.customer_id for r in requests)
    if requests:
        print(f"Erasing {len(customers)} customer(s) for {len(requests)} request(s)")
        # First, so that the vault refresh (gridprice.pii.vault) skips them from now on.
        _list_erased(spark, catalog, customers)
    # Then tell the source, before the landing files are cleaned: the next delivery leaves
    # them out. The whole list every time, so a lost or stale file is fixed by any run.
    listed = spark.table(f"{catalog}.pii.erased_customers").select("customer_id").collect()
    erased = checked_ids(row.customer_id for row in listed)
    landing.publish_erased(control_file(landing_root), erased)
    print(f"Published {len(erased)} erased customer(s) to {control_file(landing_root)}")
    if not requests:
        print("No pending erasure requests")
        return []
    meters = meters_of(spark, catalog, customers)

    counts: dict[str, int] = {}
    for location in LOCATIONS:
        table = f"{catalog}.{location.table}"
        if not location.erase or not spark.catalog.tableExists(table):
            continue
        where = predicate(location, customers, meters)
        deleted = spark.sql(f"DELETE FROM {table} WHERE {where}").collect()[0][0]  # noqa: S608
        if deleted and purge:
            # DELETE only marks the rows as gone (a deletion vector); PURGE rewrites the files
            # without them. The old files stay in the table's history until VACUUM.
            spark.sql(f"REORG TABLE {table} APPLY (PURGE)")
        counts[location.table] = deleted
        print(f"{location.table}: deleted {deleted}")

    removed = landing.erase(landing_root, customers, meters, keep_mtime=keep_mtime)
    for dataset, rows in removed.items():
        counts[dataset] = rows
        print(f"{dataset}: removed {rows} rows")
    audit(spark, catalog, audit_rows(requests, "erased", meters, counts))
    return customers


def verify(
    spark: SparkSession,
    catalog: str,
    landing_root: Path,
    extra: Callable[[Sequence[str], Sequence[str]], dict[str, int]] | None = None,
) -> list[str]:
    """Check that every erased request's customer is gone; returns the customers checked.

    ``extra(customers, meters)`` adds counts from other places (the twin's files on disk).
    """
    catalog = checked_catalog(catalog)
    requests = pending(spark, catalog, erased=True)
    if not requests:
        print("No erased requests to verify")
        return []
    customers = checked_ids(r.customer_id for r in requests)
    meters = meters_of(spark, catalog, customers)

    found: dict[str, int] = {}
    for location in LOCATIONS:
        table = f"{catalog}.{location.table}"
        if spark.catalog.tableExists(table):
            where = predicate(location, customers, meters)
            found[location.table] = spark.sql(
                f"SELECT count(*) FROM {table} WHERE {where}"  # noqa: S608
            ).collect()[0][0]
    found.update(landing.scan(landing_root, customers, meters))
    if extra:
        found.update(extra(customers, meters))
    left = {where: rows for where, rows in found.items() if rows}

    audit(spark, catalog, audit_rows(requests, "failed" if left else "verified", meters, found))
    if left:
        raise RuntimeError(f"Erased customers are still found: {left}")
    print(f"Verified: {', '.join(customers)} found in none of {len(found)} locations")
    return customers


def vacuumable(spark: SparkSession, catalog: str) -> list[Row]:
    """Verified requests not vacuumed yet, whose last erase is older than the retention window."""
    return spark.sql(f"""
        SELECT r.request_id, r.customer_id, r.requested_at
        FROM {catalog}.pii.erasure_requests AS r
        WHERE EXISTS (SELECT 1 FROM {catalog}.pii.erasure_audit a
                      WHERE a.request_id = r.request_id AND a.step = 'verified')
          AND NOT EXISTS (SELECT 1 FROM {catalog}.pii.erasure_audit a
                          WHERE a.request_id = r.request_id AND a.step = 'vacuumed')
          AND (SELECT max(a.at) FROM {catalog}.pii.erasure_audit a
               WHERE a.request_id = r.request_id AND a.step = 'erased')
              <= current_timestamp() - INTERVAL {RETENTION_HOURS} HOURS
        ORDER BY r.requested_at
    """).collect()  # noqa: S608 - catalog is checked by the caller


def _last_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"])


def _files_deleted(spark: SparkSession, table: str, after: int) -> int:
    """Files the VACUUM after version ``after`` deleted, from its VACUUM END history row."""
    rows = spark.sql(f"""
        SELECT operationMetrics['numDeletedFiles'] AS files
        FROM (DESCRIBE HISTORY {table})
        WHERE operation = 'VACUUM END' AND version > {after}
    """).collect()  # noqa: S608 - table is built from checked names
    return sum(int(row["files"] or 0) for row in rows)


def vacuum(spark: SparkSession, catalog: str) -> list[str]:
    """VACUUM the erased tables for requests past the retention window; returns the customers.

    Databricks only: Unity Catalog OSS refuses VACUUM, and the twin rebuilds its tables instead
    (ADR 0013). Silver and Gold are pipeline materialized views, which refuse VACUUM and time
    travel; the pipeline cleans up their files (ADR 0016).
    """
    catalog = checked_catalog(catalog)
    requests = vacuumable(spark, catalog)
    if not requests:
        print(f"No verified erasure older than {RETENTION_HOURS} hours to vacuum")
        return []
    customers = checked_ids(r.customer_id for r in requests)

    deleted: dict[str, int] = {}
    for location in LOCATIONS:
        table = f"{catalog}.{location.table}"
        if not location.erase or not spark.catalog.tableExists(table):
            continue
        before = _last_version(spark, table)
        spark.sql(f"VACUUM {table}")
        deleted[location.table] = _files_deleted(spark, table, before)
        # DRY RUN lists the files VACUUM would delete now: none, if it deleted every file
        # removed before the window, the person's old files included.
        left = spark.sql(f"VACUUM {table} DRY RUN").collect()
        if left:
            raise RuntimeError(f"{location.table}: {len(left)} file(s) past retention left")
        print(f"{location.table}: VACUUM deleted {deleted[location.table]} file(s)")

    audit(spark, catalog, audit_rows(requests, "vacuumed", [], deleted))
    print(f"Vacuumed: {', '.join(customers)}")
    return customers
