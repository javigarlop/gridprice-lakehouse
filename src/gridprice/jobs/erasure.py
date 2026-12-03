"""GDPR erasure on Databricks: remove a customer everywhere, then prove they are gone.

A row in ``pii.erasure_requests`` starts the erasure job (a table update trigger). Its tasks:

1. ``--step erase``: list the customer in ``pii.erased_customers`` first, so a vault refresh
   running at the same time can't bring them back. Then ``DELETE`` their rows from the vault,
   Bronze, the bill mart and Elementary's row samples, and ``REORG TABLE … APPLY (PURGE)``,
   because a ``DELETE`` only marks rows in a deletion vector and the data stays in the files.
   Then rewrite the landing files that hold them. Every run, even with nothing pending, it
   also publishes the whole erased list to ``<landing>/control/erased_customers.txt``, which
   the synthetic delivery reads so it stops delivering those customers.
2. A pipeline update recomputes Silver and Gold from the cleaned Bronze tables.
3. ``--step verify``: count the customer's rows in every table and landing file. All zero
   writes a ``verified`` audit row; anything left writes ``failed`` and fails the task, and the
   next run tries again (a request counts as pending until it is verified).

Each step appends one row per request to ``pii.erasure_audit``, with the rows it deleted or
found per location. Old table versions keep the person until ``VACUUM`` removes files older
than the retention window (ADR 0011).

Runs as a job task only: the landing files are read through /Volumes.
"""

import argparse
import re
import sys
from collections.abc import Sequence
from pathlib import Path

from databricks.connect import DatabricksSession
from pyspark.sql import Row, SparkSession

# Serverless runs the file with exec(compile(...)), which defines no __file__ (see pii_vault).
_script = globals().get("__file__") or sys.argv[0]
sys.path.insert(0, str(Path(_script).resolve().parents[2]))

from gridprice.erasure import landing  # noqa: E402
from gridprice.erasure.tables import LOCATIONS, Location, checked_ids, predicate  # noqa: E402

AUDIT_ROWS = "_erasure_audit_rows"
_BY_CUSTOMER = Location("", "customer_id", erase=False)


def _catalog(catalog: str) -> str:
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


def erase(spark: SparkSession, catalog: str, landing_root: Path) -> None:
    catalog = _catalog(catalog)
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
        return
    meters = meters_of(spark, catalog, customers)

    counts: dict[str, int] = {}
    for location in LOCATIONS:
        table = f"{catalog}.{location.table}"
        if not location.erase or not spark.catalog.tableExists(table):
            continue
        where = predicate(location, customers, meters)
        deleted = spark.sql(f"DELETE FROM {table} WHERE {where}").collect()[0][0]  # noqa: S608
        if deleted:
            # DELETE only marks the rows as gone (a deletion vector); PURGE rewrites the files
            # without them. The old files stay in the table's history until VACUUM.
            spark.sql(f"REORG TABLE {table} APPLY (PURGE)")
        counts[location.table] = deleted
        print(f"{location.table}: deleted {deleted}")

    for dataset, removed in landing.erase(landing_root, customers, meters).items():
        counts[dataset] = removed
        print(f"{dataset}: removed {removed} rows")
    audit(spark, catalog, audit_rows(requests, "erased", meters, counts))


def verify(spark: SparkSession, catalog: str, landing_root: Path) -> None:
    catalog = _catalog(catalog)
    requests = pending(spark, catalog, erased=True)
    if not requests:
        print("No erased requests to verify")
        return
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
    left = {where: rows for where, rows in found.items() if rows}

    audit(spark, catalog, audit_rows(requests, "failed" if left else "verified", meters, found))
    if left:
        raise RuntimeError(f"Erased customers are still found: {left}")
    print(f"Verified: {', '.join(customers)} found in none of {len(found)} locations")


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--step", required=True, choices=["erase", "verify"])
    args = parser.parse_args(argv)
    step = erase if args.step == "erase" else verify
    step(_spark(), args.catalog, Path(f"/Volumes/{args.catalog}/landing/raw"))


def _spark() -> SparkSession:
    # In a job, this returns the task's session; locally, Databricks Connect builds a remote one.
    return DatabricksSession.builder.getOrCreate()


if __name__ == "__main__":
    main()
