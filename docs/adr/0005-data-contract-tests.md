# 0005: Test data contracts through Spark on the twin and a SQL warehouse on Databricks

- **Status:** Accepted
- **Date:** 2026-11-29 (Phase 1, spike 4)

## Context

Phase 3 adds ODCS data contracts for the Gold and mart tables, checked in CI (PLAN.md §6). One
contract file should hold on both targets: the twin (Spark 4.2.0, Delta Lake 4.4.1, Unity
Catalog OSS 0.7.0) and Databricks Free Edition. The spike asked whether `datacontract test`
(datacontract-cli 1.2.11, MIT; its checks run on ibis, not Soda Core) can test the same contract
against local Delta tables and against Unity Catalog on Databricks.

## Options

How `datacontract test` can reach each target:

- **Twin, by path:** server `type: local, format: delta`. DuckDB's Delta reader (`delta_scan`)
  reads the table's files directly, without UC.
- **Twin, through UC:** server `type: databricks`, with datacontract used as a Python library
  on the twin's own Spark session (`DataContract(..., spark=spark)`). ibis's pyspark backend
  queries the table through Spark, so through UC.
- **Databricks:** server `type: databricks`, through a SQL warehouse
  (`DATACONTRACT_DATABRICKS_HTTP_PATH`), signed in with a CLI profile
  (`DATACONTRACT_DATABRICKS_PROFILE`), a token, or a service principal.

## Spike results

`spikes/datacontract/` (`make spike-datacontract`, `make spike-datacontract-dev`), run on
2026-11-29. The contract (`bronze_prices.odcs.yaml`, ODCS v3.1.0) covers Bronze prices: 8
columns with logical types only, `required`, a range on `mtu_minutes`, and two SQL quality
checks (not empty; one row per zone, MTU and landed file). `load_twin.py` loads the 6 local
landed files (576 rows) into the twin twice: as a UC managed table `gridprice_twin.bronze.prices`
and as an external Delta table written by path.

| # | Target | Result |
|---|---|---|
| 1 | Twin, external Delta table, by path (DuckDB) | **Pass,** 28 of 28 checks |
| 2 | Twin, UC managed table, by path (DuckDB) | **Refused:** "a catalog-managed Delta table: reading it directly from storage would skip commits that are only tracked by the catalog" |
| 3 | Twin, UC managed table, through the twin's Spark session | **Pass,** 28 of 28 checks |
| 4 | Databricks, `gridprice_dev.bronze.prices`, SQL warehouse, CLI profile | **Pass,** 28 of 28 checks (19.7 s, including warehouse start) |

Findings:

- **Every UC managed table on the twin is catalog-managed.** Tables created by `spark-pipelines`
  (spike 2) and by a plain `writeTo(...).create()` both get reader features `catalogManaged`,
  `deletionVectors`, `v2Checkpoint` and `columnMapping`. A path reader can't see commits that
  only the catalog tracks, so DuckDB refuses them, by design. External tables written by path
  use the oldest protocol (reader 1, writer 2) and read fine.
- **Logical types are portable, physical types aren't.** With only `logicalType`, datacontract
  checks the type category, which passed on DuckDB, Spark and Databricks alike. A
  `physicalType` is checked against each platform's native type name, which differs.
- **ODCS v3.1.0 is needed for `timestamp`.** v3.0.2's logical types have no `timestamp`.
- **Undeclared columns don't fail the test.** Databricks Bronze has columns the contract doesn't
  list (`run`, `_source_modified_at`, and those Auto Loader adds); all checks passed.
- **The SQL quality checks ran unchanged** on DuckDB, Spark and Databricks SQL.

## Decision

- **One ODCS v3.1.0 contract per table, with logical types only,** tested on both targets.
- **On the twin, contracts are tested through Spark:** datacontract as a library on the twin's
  Spark session, against server `type: databricks` with the twin's catalog. The tables the
  contracts cover (Gold, marts) are UC managed tables, which path readers refuse.
- **On Databricks, with `datacontract test` through the SQL warehouse,** server `type:
  databricks`.

## Consequences

- Phase 3 adds `datacontract-cli[dataframe]` to the Dagster image's `requirements.txt` (the
  spike installs it at run time, without pinned dependencies). Contract tests can then run as a
  Dagster step or asset check on the twin.
- The twin's contract server is declared `type: databricks` although it isn't Databricks: that's
  the server type datacontract runs through a Spark session. Comment it in each contract.
- In CI, Databricks contract tests need the `gridprice-ci` service principal
  (`DATACONTRACT_DATABRICKS_CLIENT_ID` / `_CLIENT_SECRET`) with `CAN USE` on the warehouse and
  `SELECT` on the tables. Not tested yet. Each run also starts the warehouse, which uses
  Free Edition's daily quota.
- Phase 3 decides whether contracts should fail on undeclared columns.
- DuckDB suggests attaching the catalog (`ATTACH ... (TYPE unity_catalog)`) to read managed
  tables. datacontract has no such mode for DuckDB; PLAN.md §3's DuckDB serving layer (Phase 6)
  will need it, so test it then.

## References

- [datacontract-cli](https://github.com/datacontract/datacontract-cli)
- [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/)
- [Delta Lake protocol: table features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)
