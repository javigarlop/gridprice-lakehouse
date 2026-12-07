# 0013: GDPR erasure on the twin: purge by rebuilding, because UC OSS blocks REORG and VACUUM

- **Status:** Accepted
- **Date:** 2026-12-07 (Phase 4)

## Context

On Databricks, an erasure deletes the person's rows, purges them from the files with `REORG
TABLE … APPLY (PURGE)`, and later `VACUUM` removes the old table versions (ADR 0011). The twin
needs the same guarantee: after an erasure the person is found nowhere, including in the files
on disk and in table history.

## Probe

`spikes/twin_erasure/probe.py` (`make probe-twin-erasure`, 2026-12-07), Unity Catalog OSS 0.7.0,
Delta 4.4.1, Spark 4.2.0. It used a throwaway schema `spike_erasure` with 1,000 rows in one file
and erased one person. It only read the twin's real tables.

| Step | Managed table (catalogManaged, like every twin table) | External table (`LOCATION …`) |
|---|---|---|
| `DELETE` | Works; writes a deletion vector (`numDeletionVectorsAdded: 1`). The row stays in the Parquet file | Same |
| `REORG … APPLY (PURGE)` | **Refused:** `DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION: DATA_REORGANIZATION is blocked by the catalog for Catalog-Managed tables` | Works; file rewritten without the row |
| Time travel after the purge | Finds the row | Finds the row (the old file is still in the history) |
| `VACUUM` (7 days, and `RETAIN 0 HOURS`) | **Refused:** `DATA_CLEANUP is blocked by the catalog for Catalog-Managed tables` | Works; old files deleted, time travel to the row fails |
| `DROP TABLE` | Unregisters the table; **the folder and its files stay on disk** | — |

The twin's real tables, read-only:

- All are `MANAGED` Delta tables.
- Silver and Gold, materialized views on Databricks, are ordinary tables here. Each open-source
  `spark-pipelines` refresh writes `TRUNCATE`, `SET TBLPROPERTIES` and `WRITE`, and every earlier
  `WRITE` can still be read with time travel. For example, `gold.consumption_cost VERSION AS
  OF 1` returned 6,525,010 rows; the current version has 6,717,747. A Databricks MV refuses
  time travel.
- dbt's `CREATE OR REPLACE TABLE` keeps the earlier versions too.
- The storage root held 2 folders that no table owned (about 20 KB each), left behind by
  earlier drops.

So with the Databricks flow alone, an erased person would stay on the twin's disk for good:
in the files of every table they were in, and reachable through time travel.

## Options

- **A. Logical erasure only:** `DELETE`, recompute, verify the current state, and document that
  the physical purge is Databricks-only. Cheap, but "found nowhere" would be false on the twin.
- **B. Erase by rebuilding:** drop every table that holds or held the person, delete their
  folders, and rebuild everything from the cleaned landing files.
- **C. External tables everywhere,** so that `REORG` and `VACUUM` work. Nobody has checked that
  open-source `spark-pipelines` can write external tables, and it would change the whole twin.

## Decision

Option B, built on A: the same `erase` → recompute → `verify` steps as Databricks, where the
recompute is a full rebuild.

The steps are shared: `gridprice.erasure.flow` holds `erase` and `verify`, used by the
Databricks job (`gridprice.jobs.erasure`, `purge=True`) and by the twin (`purge=False`). The
twin adds the following (`gridprice.erasure.twin`, `gridprice_orchestration.erasure`):

1. **Request.** `make twin-erasure-request CUSTOMER=C000123` inserts into
   `pii.erasure_requests` and queues `erasure_job` through the webserver's workspace. The twin
   has no table update trigger, and a sensor would need a Spark session on every tick to read
   the table; UC OSS's table metadata doesn't change on a commit (`delta.lastUpdateVersion`
   stays 0).
2. **`erasure_job`:**
   - `erase` does what it does on Databricks: lists the customer, publishes the erased list,
     runs `DELETE`, rewrites the landing files and writes an audit row. The rewritten landing
     files keep their old modification time (`keep_mtime`), because `landing_sensor` would start
     a pipeline run in the middle of the erasure.
   - `drop_for_rebuild` drops every table in bronze, silver, gold and marts, plus
     `pii.customer_vault`, and deletes their folders, the pipeline checkpoints and any orphan
     folder. The request, audit and erased tables are kept: they name the customer on purpose
     (Art. 5(2)).
3. **Rebuild.** The `rebuild_after_erasure` run-status sensor starts `pipeline_job`. Without
   checkpoints, Bronze reads every landing file again. Then Silver, Gold, the vault, dbt and the
   grants run, all into new tables without the person and without history.
4. **Verify.** `verify_after_rebuild` starts `erasure_verify_job`. It runs the shared `verify`
   (every table and landing file) and also reads every data file under the storage root raw,
   so deletion vectors don't hide anything. A file holding a customer or meter ID fails the
   check (`warehouse/data_files`).

The source stops delivering the person, as on Databricks:

- The `landing/synthetic` asset reads `/twin/landing/control/erased_customers.txt`.
- `make twin-deliver` stops copying the synthetic datasets from `landing/` once someone is
  erased, because `make generate` doesn't know who was erased.

The auditor gets `USE SCHEMA` on `pii` and `SELECT` on the three erasure tables, never on the
vault, which isn't masked on the twin. The vault asset creates the erasure tables on every run
from `governance/databricks/erasure.sql`, as the Databricks governance task does, so the grants
always find them.

## Verified (2026-12-07, twin)

`make twin-erasure-request CUSTOMER=C000002`. This is the customer erased on dev and prod, but
on the twin they were still present.

| Run | Job | Started (UTC) | Duration | Result |
|---|---|---|---|---|
| `1ca23821` | `erasure_job` (queued by the make target) | 12:19:37 | 154 s | `erase`: 1 customer. `drop_for_rebuild`: 23 tables dropped and their files deleted, the checkpoints, 2 orphan folders |
| `887191ba` | `pipeline_job` (sensor `rebuild_after_erasure`) | 12:22:51 | 688 s | Full rebuild from landing, then vault, dbt and grants |
| `ab6148b7` | `erasure_verify_job` (sensor `verify_after_rebuild`) | 12:34:37 | 87 s | **Failed:** the Spark JVM was OOM-killed (`oom_kill 1`) while `files_holding` read a 40 MB readings file whole. It crashed before writing an audit row, so the request stayed pending |
| `ce5447d1` | `erasure_verify_job` (`make twin-erasure-verify`, after the fix: batches of 65,536 rows) | 12:37:30 | 85 s | `verified` |

| Location | `erase` deleted | `verify` found |
|---|---|---|
| `pii.customer_vault` | 1 | 0 |
| `bronze.customers` / landing customers files | 35 / 35 | 0 / 0 |
| `bronze.meters` / landing meters files | 35 / 35 | 0 / 0 |
| `bronze.readings` / landing readings files | 3,375 / 3,375 | 0 / 0 |
| `marts.monthly_bill` | 3 | 0 |
| Silver ×6, Gold, `marts.customers_masked` (+ `_es`, `_nl`, `_de`) | dropped and rebuilt | 0 each |
| Every data file under the storage root, read raw | — | 0 files |

After the rebuild:

- the vault and `marts.customers_masked` hold 1,999 customers;
- the bills went from 6,000 to 5,997;
- `silver.readings` and Gold went from 6,717,747 to 6,714,389 rows (−3,358: the 3,375 Bronze rows minus duplicates and quarantined rows), and Gold still equals Silver;
- `gold.consumption_cost`, `bronze.readings` and `pii.customer_vault` each have 2 versions in their history, so no earlier version holds the person;
- `make test-twin-roles`: 27 passed. The auditor reads `pii.erasure_audit` and `pii.erased_customers`, and is still refused the vault.

| Step | Duration |
|---|---|
| Request → `erasure_job` start (queue) | 15 s |
| `erasure_job` | 154 s |
| → rebuild start (sensor) | 40 s |
| Rebuild (`pipeline_job`) | 688 s |
| → verify start (sensor) | 18 s |
| Verify | 85–87 s |
| **Request → `verified`** | **19.4 min** as run, including the failed verify and the fix. Without that failure: **16.7 min** (verify ending at 12:36:04) |

## Consequences

- **An erasure on the twin costs a full rebuild,** about as long as a fresh pipeline run. It
  replaces Databricks' `VACUUM` wait: the person leaves the history right away.
- **The twin's erasure doesn't wait 7 days.** Databricks keeps the person in old versions until
  `VACUUM`; the twin's rebuild deletes the old versions with the folders.
- **A failed rebuild leaves the twin empty** until `make twin-pipeline` runs. Then
  `make twin-erasure-verify` checks the erasure: only a rebuild started by the sensor triggers
  verification on its own.
- **Orphan folders are deleted** if no table in any catalog owns them. A table being created
  outside Dagster at that moment (`make test-twin` in its own catalog) could lose its folder;
  don't run the two at once.
- **The disk check reads files, not the Delta log.** The rebuild deletes the old logs with the
  folders. The new logs' column statistics come only from data without the person.
- **Erasure on the twin stays at the catalog level:** anyone with access to `.twin/warehouse/`
  reads files directly (ADR 0012). The local `landing/` folder from `make generate` still holds
  the person; it sits outside the twin, like a developer's laptop copy.
- If a later UC OSS or Delta release allows `REORG` and `VACUUM` on catalog-managed tables, the
  twin can switch to `purge=True` and drop the rebuild. Re-run the probe after each upgrade.

## References

- [ADR 0011: GDPR erasure on Databricks](0011-gdpr-erasure-on-databricks.md)
- [ADR 0012: grants on the twin](0012-grants-on-the-twin.md)
- [ADR 0008: Bronze, then Silver on the twin](0008-bronze-then-silver-on-the-twin.md)
- `spikes/twin_erasure/probe.py`: the probe, and the error text quoted above
