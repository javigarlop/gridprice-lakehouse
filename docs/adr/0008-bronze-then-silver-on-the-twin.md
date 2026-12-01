# 0008: Bronze, then Silver, as two pipeline runs on the twin

- **Status:** Accepted
- **Date:** 2026-12-01 (Phase 2)

## Context

On Databricks, one Lakeflow pipeline update loads Bronze and rebuilds Silver. The twin ran the
same code as one open-source `spark-pipelines` run (Spark 4.2), with one spec for both layers.

The end-to-end re-delivery test (`make test-twin`, `tests/twin/test_redelivery.py`) found that
Silver on the twin showed each delivery **one run late**. In the third run, every corrected file
reached Bronze (corrected readings, a corrected tariff snapshot, a price re-fetch), but none of
them reached Silver. A fourth run with no new files then showed all of them.

The flow log of that run gave the reason. All Silver flows started at 11:27:31, together with
the Bronze flows, and Bronze finished at 11:28:03. Silver read Bronze as it was before the run.

Small probe pipelines (2026-12-01) narrowed it down:

- Silver waits for Bronze in every form of the read: `bronze.x`, `x`, the three-part name, and
  through a temporary view.
- It waits on the first run, and on later runs of a materialized view.
- It doesn't wait on a **later run in which a streaming table loads new files**. The real
  `bronze/tariffs.py` and `silver/tariffs.py` alone reproduce it. The second run's Silver flows
  started at 11:55:55, with Bronze, and Bronze finished at 11:56:07.

Databricks doesn't have the problem. In dev's latest update (2026-12-01), every Bronze flow
completed at 08:59:26 before the first checked dataset started, and Silver started after them.

## Options

- **Run the one pipeline twice.** Simple, but it doubles every run, and Silver of the first run
  is still wrong, so anything reading between the two runs sees stale data.
- **Silver as plain batch jobs outside `spark-pipelines`.** Silver would no longer be the same
  pipeline code as on Databricks (PLAN.md §4).
- **Two specs, run one after the other.** The same pipeline files, split by layer:
  `twin.bronze.spark-pipeline.yml` (`bronze/**`, `bronze_twin/**`) and
  `twin.silver.spark-pipeline.yml` (`silver/**`). Silver reads Bronze as finished tables of the
  catalog.

## Decision

Two specs, run one after the other: Bronze, then Silver once Bronze has finished. The Dagster asset
`gridprice_pipeline` runs both (`PIPELINE_SPECS`) and fails on the first one that fails or
times out. The re-delivery test runs them the same way.

The Bronze spec keeps the old spec's name and storage location
(`/twin/warehouse/_pipelines/gridprice`), so the file source's record of files already read is
kept and the twin's Bronze doesn't load them again. Databricks keeps one pipeline: it orders
the flows correctly.

## Consequences

- Silver on the twin takes a delivery in the same run that loads it. The re-delivery test's
  corrected run checks this.
- Each twin update starts two Spark JVMs in turn instead of one, so it pays Spark's start-up
  twice. They don't run at the same time, so peak memory doesn't rise.
- The twin's pipeline graph has a gap where Databricks has an edge: Silver's reads of Bronze are
  plain catalog reads. Dagster's asset graph still shows Bronze to Silver (`SILVER` in
  `gridprice_orchestration.pipeline`).
- Worth reporting upstream (Apache Spark, Spark Declarative Pipelines): a materialized view
  downstream of a streaming table that loads new data doesn't wait for that table. If a later
  Spark release fixes it, the twin can go back to one spec.
