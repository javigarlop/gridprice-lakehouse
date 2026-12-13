# 0023: Delta Lake and Unity Catalog OSS, not Iceberg and Polaris, for the twin

- **Status:** Accepted
- **Date:** 2026-12-13 (Phase 6)

## Context

The twin needs an open table format and a catalog with grants. The production target is
Databricks Free Edition, where Lakeflow pipelines write Delta tables and Unity Catalog governs
them. PLAN.md §3 chose **Delta Lake 4.4 with Unity Catalog OSS 0.7** in Phase 0. It turned
down Iceberg and Apache Polaris in one line: "already covered in flight-lakehouse", the
streaming project, which uses them. PLAN.md §6 asks for the comparison in an ADR.

This ADR is written after Phases 1–5, so the Delta and UC OSS column below comes from this
project's spikes and probes. The Iceberg and Polaris column comes from their documentation and
was not tried here.

## The options

| Need | Delta 4.4.1 + UC OSS 0.7.0 (chosen) | Iceberg + Polaris (not tried here) |
|---|---|---|
| **Same pipeline code as Databricks** | Yes. The same `pyspark.pipelines` files run under open-source `spark-pipelines` and Lakeflow (spike 2, ADR 0003), and write Delta on both. The twin adds one file, `bronze_twin/customers.py`, because COPY INTO is Databricks-only (ADR 0006) | On Databricks, Lakeflow's tables are Delta. Iceberg on the twin would mean a different format from production, for the same code |
| **Same names and grants as Databricks** | Three-level names (`catalog.schema.table`) and `GRANT … ON SCHEMA` to users. `governance/oss/grants.yml` follows the Databricks grants (ADR 0012) | Polaris grants privileges to catalog roles, which go to principal roles, which go to principals. A different model to map the roles onto |
| **Erasure** | `DELETE` works (a deletion vector). `REORG … APPLY (PURGE)` and `VACUUM` are **refused** on catalog-managed tables, so the twin rebuilds (ADR 0013) | Row-level deletes, then `rewrite_data_files` and `expire_snapshots`. Whether Polaris allows them on its tables was not checked |
| **Readers outside Spark** | DuckDB **refuses** a catalog-managed Delta table by path: it would miss commits only the catalog knows (ADR 0005) | Readers go through the REST catalog by design |
| **A refused write** | **Hangs** in the commit client's retries (ADR 0012) | Not tested |
| **SCD2 and CDC** | AUTO CDC fails on open-source Delta 4.4.1, with or without UC (ADR 0003). SCD2 is built in Silver instead (ADR 0007) | Not tested |
| **Maturity** | UC OSS is a sandbox project whose APIs are "not stable". Pinned at 0.7.0 | Iceberg's spec and REST catalog API are stable. Polaris is an Apache project |

## Decision

- **Delta Lake and Unity Catalog OSS on the twin.** The reason is production. The twin exists to
  run the Databricks code and governance design without Databricks (ADR 0021). That only holds
  if it writes the same table format, under the same names, with the same kind of grants.
  Iceberg would be a different stack, not a twin.
- **Versions stay pinned:** Spark 4.2.0, Delta 4.4.1, UC OSS 0.7.0. They are a matched set:
  catalog-managed commits need a Delta release and a UC release that agree.
- **Iceberg and Polaris stay in `flight-lakehouse`.** Between them, the two projects cover both
  formats and both open catalogs.
- **Iceberg interop on Databricks is not used.** Unity Catalog can expose Delta tables to Iceberg
  readers, and Databricks has managed Iceberg tables. Nothing here needs them, so they stay out.

## Consequences

- **Every twin table is catalog-managed.** Tables made by `spark-pipelines` and by
  `writeTo(...).create()` get the `catalogManaged`, `deletionVectors`, `v2Checkpoint` and
  `columnMapping` features (ADR 0005). So:
  - only Spark, through UC OSS, reads them. The contracts are tested through Spark on the twin,
    and a DuckDB reader for the Evidence site would need the catalog's API, not file paths;
  - UC OSS blocks `REORG` and `VACUUM` on them. The twin's erasure drops and rebuilds 23
    tables, 16.9 min against 6.3–7.2 min on Databricks (COST.md);
  - a write refused by the catalog hangs, so every twin job that writes has a timeout.
- **The format is the same on both targets, the catalog isn't.** UC OSS has no masks, row
  filters, tags or lineage, and its views run with the caller's rights. ADR 0021 lists each gap
  and its counterpart on the twin.
- **Moving to Iceberg would touch more than the twin.** The pipelines, dbt models, grants and
  erasure code are shared with Databricks, so changing the twin's format would split the code
  or move production too.
- **An upgrade can change this ADR.** If a later UC OSS or Delta release allows `REORG` and
  `VACUUM` on catalog-managed tables, rerun `make probe-twin-erasure` (ADR 0013). If a Delta
  release supports AUTO CDC, rerun `make spike-auto-cdc` (ADR 0003).

## References

- [ADR 0003: No AUTO CDC on the open-source twin; SCD2 with dbt snapshots](0003-auto-cdc-on-the-twin.md)
- [ADR 0005: Test data contracts through Spark on the twin and a SQL warehouse on Databricks](0005-data-contract-tests.md)
- [ADR 0007: SCD2 from daily snapshots in Silver, with window functions](0007-scd2-from-snapshots-in-silver.md)
- [ADR 0012: Grants on the twin: Unity Catalog OSS authorization with three test users](0012-grants-on-the-twin.md)
- [ADR 0013: GDPR erasure on the twin: purge by rebuilding, because UC OSS blocks REORG and VACUUM](0013-gdpr-erasure-on-the-twin.md)
- [ADR 0021: Unity Catalog on Databricks vs Unity Catalog OSS](0021-unity-catalog-on-databricks-vs-uc-oss.md)
- [COST.md](../../COST.md)
- [Delta Lake: catalog-managed tables](https://docs.delta.io/)
- [Unity Catalog OSS](https://docs.unitycatalog.io/)
- [Apache Iceberg: maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
- [Apache Polaris: access control](https://polaris.apache.org/)
