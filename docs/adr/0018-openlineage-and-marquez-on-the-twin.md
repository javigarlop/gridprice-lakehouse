# 0018: OpenLineage to Marquez on the twin, with declared lineage for the pipeline

- **Status:** Accepted
- **Date:** 2026-12-09 (Phase 4)

## Context

PLAN.md Phase 4 asks for OpenLineage → Marquez lineage on the twin. On Databricks, Unity Catalog
records lineage on its own (the screenshots in `docs/img/`). PLAN.md §3 chose Marquez over
OpenMetadata and DataHub because those need 6–8 GB.

## Spikes (2026-12-09)

- **Marquez 0.51.1 on Postgres 18.7.**
  - 0.51.1 (2025-03) is the newest release; the project still merges commits (2026-04).
  - Its Flyway 8.5 warns that Postgres 18 is untested past 14, then applies its 91 migrations.
  - The image is amd64 only, so it runs emulated on Apple silicon: the API is up in about 40 s
    and uses about 360 MiB.
  - The image's config hard-codes the database password, and search needs OpenSearch.
- **OpenLineage Spark listener 1.55.0 on Spark 4.2 with UC OSS:** it works, and jobs succeed.
  - A written table gets its UC name through the `symlinks` facet
    (`gridprice_twin.<schema>.<table>`, namespace `unitycatalog://uc:8080`).
  - A table that is only read is named by its storage path (`file:/twin/warehouse/_managed/…/
    tables/<uuid>`). Marquez joins the two through the symlink.
  - Reads of `_delta_log` show up as extra datasets.
- **Memory.** Docker has 3.8 GiB, and `dagster-code` reaches its 2.5 GiB limit on every pipeline
  run. Two extra Spark containers during the spike were enough to hang a Silver run (twin run
  `628f1495`).

## Decision

Made with the project owner on 2026-12-09.

- **Marquez is opt-in:** the compose profile `lineage`.
  - `make twin-lineage-up` starts it: the UI on http://localhost:3001 and the API on
    http://localhost:5002 (macOS's AirPlay takes 5000). `make twin-lineage-down` stops it.
  - Services:
    - `marquez-db` creates the role and database idempotently in the twin's Postgres
      (`postgres/init/02-marquez.sh`, since the existing volume never reruns the init folder);
    - `marquez` 0.51.1 runs with its own `marquez/marquez.yml` (password from the
      environment, search off), `-Xmx320m` and a 640 MiB limit;
    - `marquez-web` runs with a 192 MiB limit.
  - They're on the default network only. The role network stays uc-only, and a compose test
    checks it.
- **The listener runs in `dagster-code` only.** `OPENLINEAGE_URL` makes `with-uc-token.sh` add the
  package and the listener to that container's copy of `spark-defaults.conf`, with a 2 s
  timeout. The shared file is unchanged, so the role sessions' offline Ivy cache never needs
  the jar. While Marquez is down, events are dropped with a log line, and no run fails.
- **Declared lineage for the declarative pipeline** (`gridprice.lineage`). After the three
  `spark-pipelines` runs, `gridprice_pipeline` sends one `COMPLETE` event per Bronze, Silver
  and Gold table (16 in all).
  - The inputs are the ones `pipeline.py` already declares for Dagster's asset graph: landing
    folder → Bronze, the `SILVER` and `GOLD` maps.
  - Each job is named `spark_pipelines.<schema>.<table>` and has a documentation facet that says
    the lineage is declared, not observed.
  - It uses plain HTTP from the standard library. A failure is logged and never fails the run.
- **dbt needs no `dbt-ol`:** dbt-spark's `session` method runs in the same container, so the
  listener sees dbt's SQL.

## Verified (twin, 2026-12-09)

Run `1bfef005`, pipeline with the listener: 10:52–11:20 UTC, SUCCESS. Marquez got 42 jobs:

| Source | What Marquez got |
|---|---|
| dbt models (bill, masked tables) | Full lineage: `monthly_bill` ← Gold, `silver.customers`, `silver.tariffs`; `customers_masked` ← vault; each country table ← `customers_masked` |
| Vault `MERGE` | Full lineage: ← Bronze customers, `erased_customers` → vault |
| `spark-pipelines`, Silver and Gold | Outputs only, **no inputs** |
| `spark-pipelines`, Bronze (streaming tables) | No events |
| Noise | 54 `_delta_log` path datasets |

After the declared events were sent once (16 events), the graph upstream of
`marts.monthly_bill` has 50 nodes (22 datasets, 28 jobs) and reaches all 5 landing folders:
landing → Bronze → Silver → Gold → bill. The declared Gold inputs resolved onto the same Silver
datasets the listener had reported by path.

## Consequences

- **Observed and declared lineage sit side by side.** The pipeline's edges are only as true as
  the maps in `pipeline.py`, which also draw Dagster's asset graph. A flow that reads a table not
  in its map would be missing from both. On Databricks, Unity Catalog observes the pipeline's
  lineage itself: a fair comparison for PLAN.md §9.
- **Lineage is captured only while Marquez is up.** Runs with the profile down leave no trace in
  it.
- Read-only tables appear by storage path until something writes them, and the `_delta_log`
  datasets add noise to the dataset list, though not to the lineage between tables.
- Marquez hasn't released since 2025-03 and runs emulated. If it stalls for good, OpenLineage
  events can go to another backend without changing the listener or `gridprice.lineage`.

## References

- [OpenLineage Spark integration](https://openlineage.io/docs/integrations/spark/)
- [Marquez](https://github.com/MarquezProject/marquez)
- [ADR 0012: grants and role isolation on the twin](0012-grants-on-the-twin.md)
