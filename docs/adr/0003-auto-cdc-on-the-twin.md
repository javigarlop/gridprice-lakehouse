# 0003: No AUTO CDC on the open-source twin; SCD2 with dbt snapshots

- **Status:** Accepted; the SCD2 decision is superseded by
  [ADR 0007](0007-scd2-from-snapshots-in-silver.md) (2026-12-01). The AUTO CDC findings stand.
- **Date:** 2026-11-29 (Phase 1, spike 2)

## Context

The tariff dimension is SCD2 (Phase 3), and Silver needs idempotent upserts for late and
corrected deliveries (Phase 2). On Databricks, Lakeflow's AUTO CDC does both:
`dp.create_auto_cdc_flow(..., stored_as_scd_type=2)` keeps the history and handles out-of-order
events and deletes. The plan has the same `pyspark.pipelines` code run on Databricks and on the
twin (Spark 4.2.0, Delta Lake 4.4.1, Unity Catalog OSS 0.7.0), so the spike asked whether
open-source Spark Declarative Pipelines can run AUTO CDC on Delta tables in UC OSS.

## Options

- **AUTO CDC on both targets.** Same code everywhere; depends on this spike.
- **dbt snapshots on both targets.** One snapshot definition, run by dbt-spark on the twin and
  dbt-databricks in prod. The plan's fallback.
- **AUTO CDC on Databricks, something else on the twin.** Uses the real feature in prod, but
  needs two implementations and a test that they agree.
- **A hand-written Delta MERGE** (close the old row, insert the new one) on both targets. Same
  code, but we own the out-of-order and delete handling that AUTO CDC gives for free.

## Spike results

`spikes/auto_cdc/` (`make spike-auto-cdc`): a temporary view streams JSON CDC events into an
AUTO CDC flow with keys `tariff_id`, `sequence_by` `seq` and deletes on `op = 'DELETE'`, over
three incremental batches (insert, update, delete, an out-of-order event, a late event after a
delete). Run on 2026-11-29.

| Test | Result |
|---|---|
| SCD2 in the open-source API | **No.** `stored_as_scd_type` is typed `Literal[1, "1"]`; passing `2` raises `NOT_EXPECTED_TYPE`. The Spark Connect protocol has only `SCD_TYPE_1`, and `spark-pipelines_2.13-4.2.0.jar` has only `Scd1*` classes, so the limit is in the engine, not only the Python client. |
| `spark-pipelines` against UC OSS | **Yes,** after two twin settings (below). The graph loads, `dry-run` passes, and the run creates `gridprice_twin.spike_auto_cdc.tariffs_scd1` as a managed Delta table in UC OSS. |
| AUTO CDC SCD1 on that table | **No.** The flow fails at start with `AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE`: AUTO CDC writes through Spark's DataSource V2 row-level operations API, and the Delta table doesn't support it. |
| Is it UC OSS? | **No.** The same pipeline against Delta's own `DeltaCatalog`, with no UC (`make spike-auto-cdc-nouc`, config in `spikes/auto_cdc/nouc/`), fails with the same error. The limit is in Delta Lake 4.4.1. |

The two twin settings that open-source pipelines need, kept regardless of this result:

- **`spark.sql.sources.default: delta`** in the pipeline spec. Pipelines create tables without a
  format, Spark's default is parquet, and UC OSS refuses non-Delta managed tables ("Unity Catalog
  does not support non-Delta managed table"). Set in the spec, so pipeline code stays as on
  Databricks.
- **`storage-root.tables`** in UC OSS's `server.properties` (`infra/compose/uc/`). Pipelines
  create managed tables, and without a catalog, schema or server location UC OSS refuses them
  (HTTP 400). This is the twin's counterpart of Databricks' default storage.

The Dagster image also gained the Spark Connect client's dependencies (pandas, pyarrow,
grpcio-status, googleapis-common-protos, zstandard), because `spark-pipelines` is a Connect
client.

## Decision

- ~~**The SCD2 tariff dimension is a dbt snapshot**, the same definition on both targets
  (dbt-spark on the twin, dbt-databricks in prod). The spike's fallback.~~ Superseded: SCD2 is
  built in Silver from the Bronze snapshots (ADR 0007).
- **No AUTO CDC in shared pipeline code.** The twin can't run it, for any SCD type.

## Consequences

- ~~Phase 3 builds the tariff dimension with `dbt snapshot`.~~ Superseded by ADR 0007. AUTO CDC SCD2 isn't used in the
  project, so exam practice for it (Transformation section) has to come from the Databricks
  Academy courses.
- **Silver's idempotent upserts (Phase 2) can't use AUTO CDC on the twin either.** Phase 2 has to
  choose between a Delta `MERGE` (Delta runs it through its own rules, not the row-level API) and a
  dbt incremental model with `merge`. Not tested yet.
- Other pipeline features on the twin (streaming tables fed by append flows, materialized views)
  are not covered by this spike; Bronze on the twin tests them.
- Rerun `make spike-auto-cdc` after a Delta Lake upgrade. Today it stops at batch 1; once Delta
  supports the row-level API, the three batch checks show whether SCD1 behaves as on Databricks.

## References

- [AUTO CDC APIs (Databricks)](https://docs.databricks.com/aws/en/ldp/cdc)
- [Spark Declarative Pipelines programming guide](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html)
- [dbt snapshots](https://docs.getdbt.com/docs/build/snapshots)
