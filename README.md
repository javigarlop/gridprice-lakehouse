# gridprice-lakehouse

A governed lakehouse for a fictional EU energy retailer. It joins real ENTSO-E day-ahead
electricity prices with synthetic smart-meter customers, and bills each customer every 15-minute
market time unit (MTU). Around that it adds data contracts, PII masking, row filters, a GDPR
erasure flow that can be verified, and a measured cost per run.

It runs on two targets from one codebase:

- **Production: Databricks Free Edition.** Lakeflow Declarative Pipelines, Delta Lake, Unity
  Catalog (column masks, row filters, tags, lineage), Lakeflow Jobs and dbt-databricks. The
  pipeline, jobs, schemas and Volumes are deployed by Declarative Automation Bundles; the
  catalogs and service principals by scripts.
- **The open-source twin:** Spark 4.2, Delta Lake 4.4, Unity Catalog OSS 0.7 and Dagster, in
  Docker Compose on a laptop and in GitHub Actions. It runs the same pipeline code (customers
  aside), dbt models, contracts and erasure flow.

All personal data is synthetic ([PRIVACY.md](PRIVACY.md)). Every number below comes from
[COST.md](COST.md), [the measurements](docs/results/measurements-2026-12.md) or the ADR linked
next to it, which name the run, query or test behind it.

## In numbers

| | |
|---|---|
| Prod data (2026-12-11) | 7.9M Bronze readings, 44 days, 1,999 customers in ES, NL and DE-LU; about 178,700 readings a day |
| Data quality | 0.17% of readings quarantined, each with its reasons; 54,264 duplicates and superseded corrections dropped |
| A prod run | 5.6–6.7 min, **2.18 DBU, about $1.04** at list price (1 run measured with the dbt task) |
| GDPR erasure | request to verified in **7.0 min** on prod; old files deleted by `VACUUM` 7.3 days later (run by hand once the 7-day window had passed) |
| The twin | **3.0 GB peak** memory on a laptop; the whole twin in CI in 59.4 min (about 96 runner minutes) |
| Role isolation on the twin | 49 tests across 4 roles: what each may and may not read, and that no role session can reach the admin token, Dagster, Postgres or the laptop's ports ([ADR 0012](docs/adr/0012-grants-on-the-twin.md)) |

## Architecture

```mermaid
flowchart LR
  E[ENTSO-E API] -->|daily GitHub Actions fetch| L[(landing Volume)]
  F[synthetic generator<br/>customers, meters, readings] -->|daily delivery| L
  L -->|file arrival trigger| B[Bronze<br/>Auto Loader, COPY INTO]
  B --> S[Silver<br/>rules YAML, quarantine with reasons<br/>SCD2 tariffs and customers]
  S --> Q{quarantine gate<br/>at most 1%}
  Q -->|pass| G[Gold<br/>cost per customer per MTU]
  G --> D[dbt mart<br/>monthly bill, row filter]
  B --> V[(pii.customer_vault<br/>column masks, tags)]
  R[pii.erasure_requests] -->|table update trigger| X[erasure job<br/>erase, recompute, verify]
  X -.-> V & B & S & G & D & L
  VAC[ingest job's erasure_vacuum<br/>VACUUM, 7 days after an erasure] -.-> V & B & D
```

The ingest job (`resources/ingest.job.yml`) loads customers with COPY INTO. Then, in parallel, it
refreshes the vault and reapplies the governance SQL, and runs one pipeline update for Bronze and
Silver. If Silver quarantined more than 1% of the newest delivery's readings, a condition task
skips Gold and dbt. Otherwise it runs a second update for Gold, then `dbt build`. Pipeline tasks
retry 3 times, Python tasks twice and dbt once. An independent `erasure_vacuum` task runs on
every run.

On the twin, Dagster plays the job's part: a sensor watches the landing folder and runs the same
pipeline with open-source `spark-pipelines`, then the vault, dbt and the grants. It has no
quarantine gate.

![Dagster asset graph of the twin, from the landing folder through Bronze, Silver, Gold and the vault to the masked marts and grants](docs/img/dagster-asset-graph.svg)

### What runs where

| | Databricks | Twin |
|---|---|---|
| Pipeline | Lakeflow Declarative Pipelines, `pyspark.pipelines` | open-source `spark-pipelines`, the same code |
| Data quality | quarantine with reasons from `src/gridprice/rules/silver.yml`, plus the same rules as warn-mode Lakeflow expectations | quarantine with reasons (open-source pipelines have no expectations) |
| Quarantine gate | a condition task skips Gold and dbt above 1% | none |
| SLOs (freshness, completeness) | not checked | Dagster asset checks |
| Masking | column masks on the vault | masked tables built by dbt |
| Country scoping | row filters on the vault and the bill | a table per country |
| Erasure purge | `REORG … APPLY (PURGE)`, then `VACUUM` | a full rebuild (UC OSS refuses both) |
| Lineage | Unity Catalog, table and column level | OpenLineage to Marquez (opt-in) |
| Orchestration | Lakeflow Jobs: file arrival and table update triggers | Dagster sensors and asset checks |

Unity Catalog on Databricks is the system of record for governance. The twin proves
**catalog-level** isolation and the shared logic: any process that can read its disk can read
its tables. [ADR 0021](docs/adr/0021-unity-catalog-on-databricks-vs-uc-oss.md) compares the two
catalogs feature by feature.

## Governance

**Roles.** On Databricks, four service principals: `engineer` sees everything, `analyst` the
bill, `analyst-es` Spain's rows only, and `auditor` the erasure tables and the vault, masked.
Free Edition has no account groups, so roles are principals
([ADR 0009](docs/adr/0009-roles-as-service-principals.md)). On the twin they are UC OSS users;
the auditor reads `marts.customers_masked` instead of the vault, and the analysts read the
masked tables ([ADR 0012](docs/adr/0012-grants-on-the-twin.md)).

**One table with PII.** Personal data lives only in `pii.customer_vault`, outside Bronze. Silver,
Gold and the bill carry `customer_id` as a pseudonym. Column masks hide 9 columns from every role
but the engineer (the job's identity is listed as an engineer too). The auditor reads the vault
like this ([ADR 0010](docs/adr/0010-column-masks-on-the-vault.md)):

![Unity Catalog column masks and PII tags on the 9 personal columns of pii.customer_vault](docs/img/vault-column-masks.png)

```
C000001 | *** | *** | ***@gmail.com | *** | NULL | *** | *** | *** | ES******************0833 | ES
```

**Row filters.** The ES analyst reads 2,397 bill rows (ES only). The analyst reads all 5,997
(DE 1,800, ES 2,397, NL 1,800). A principal missing from `governance.country_access` sees nothing
([ADR 0014](docs/adr/0014-row-filters-by-country.md)).

**Contracts and SLOs.** ODCS contracts for Bronze customers, Silver prices, Gold and the bill are
tested on both targets ([ADR 0005](docs/adr/0005-data-contract-tests.md)). They also hold the
freshness and completeness SLOs that Dagster checks on the twin
([ADR 0017](docs/adr/0017-slos-in-contracts-checked-by-dagster.md)). A Presidio scan fails CI on
PII in generated data that no contract classifies
([ADR 0015](docs/adr/0015-pii-scan-with-presidio.md)).

![Dagster's readings completeness check on Gold: 7 settled days, each at least 99% complete](docs/img/dagster-slo-checks.png)

**Lineage.** Unity Catalog traces the monthly bill back through Gold and Silver:

![Unity Catalog lineage graph of marts.monthly_bill](docs/img/lineage-bill-graph.png)

## GDPR erasure

An `INSERT` into `pii.erasure_requests` starts the erasure job
([ADR 0011](docs/adr/0011-gdpr-erasure-on-databricks.md)):

1. **erase:** list the customer as erased first, so a concurrent vault refresh skips them. Then
   delete them from every table written outside the pipeline, purge the deletion vectors with
   `REORG … APPLY (PURGE)`, and rewrite the landing files that hold them.
2. **recompute:** a pipeline update. Silver and Gold lose the person.
3. **verify:** count their rows in all 13 tables and every landing file. Anything left fails the
   task, and the request stays pending.

Once the 7-day retention window has passed, the ingest job's `erasure_vacuum` task deletes the
old files on its next run, so time travel can no longer reach them
([ADR 0016](docs/adr/0016-vacuum-after-erasure.md)). So far both measured vacuums were started
by hand. The erase, verify and vacuum steps each append a row to `pii.erasure_audit`. The synthetic source stops delivering an erased
person, as a CRM told about the erasure would.

| | Request → verified | Request → old files deleted |
|---|---|---|
| Databricks prod | 7.0 min | 7.3 days |
| Databricks dev | 6.3–7.2 min | 7.9 days |
| Twin (laptop) | 16.9 min | at once (the twin rebuilds) |

![Unity Catalog lineage of the vault, with the ingest and erasure jobs](docs/img/lineage-vault-erasure.png)

## Cost

| | Databricks (prod) | Twin (laptop) | Twin (CI) |
|---|---|---|---|
| One run | 2.18 DBU, $1.04 with the dbt task; $0.30–0.39 without it | $0 | about 96 runner minutes |
| Runtime | 5.6–6.7 min | 11.3 min | 11.5 min per daily pipeline run |
| Memory | serverless, not visible | 3.0 GB peak, 0.7 GB idle | runner has 7.7 GiB |

The SQL warehouse is 52% of a run's cost for about one minute of dbt's queries, so its auto-stop
is the first saving to try. [COST.md](COST.md) explains what drives the cost and what 10× the
data would change. [ADR 0020](docs/adr/0020-cost-model-ci-runner-vs-serverless-dbus.md) records
why tests run on the twin and DBUs are spent on production only.

## CI

- **Every PR and push to `main`** (`CI`): ruff, mypy, 203 unit tests with coverage, the Presidio scan of a generated
  day, `databricks bundle validate --strict` for dev and prod, and a dependency and secret audit.
- **The whole twin** (`Twin`, weekly, on PRs labelled `twin`, and by hand): ten synthetic days,
  a daily run through the sensor, the contracts, the Spark and role tests, an erasure from request
  to verify, and the re-delivery test ([ADR 0019](docs/adr/0019-the-twin-in-ci.md)).
- **Daily data:** the ENTSO-E price fetch (with a retry workflow) and the synthetic delivery, both
  uploaded to the prod Volume.

The project is finished: since 2026-12-15 the scheduled workflows are disabled and the Databricks
jobs' triggers are paused, so the data stops on that day. `CI` still runs on every PR and push.

Deploys stay manual (`make deploy-dev`, `make deploy-prod`), as the owner.

## Run it

The twin needs Docker and [uv](https://docs.astral.sh/uv/):

```sh
make install && make dbt-deps
make twin-up        # UC OSS, Postgres, Dagster UI on http://localhost:3000

# Ten delivery days ending 2026-12-01 (--date is the last day), and synthetic prices from
# 2026-11-21 (--date is the first day; no ENTSO-E token). The Twin workflow uses dates relative
# to today; with past dates, the twin's latency SLO check fails, which is harmless.
uv run python -m gridprice.ingestion.synthetic --date 2026-12-01 --days 10
uv run python -m gridprice.ingestion.entsoe --synthetic --date 2026-11-21 --days 12

make twin-deliver   # Dagster's landing sensor runs the pipeline, the vault and dbt
make twin-grants    # the role users and their grants
make twin-sql-as ROLE=auditor Q="SELECT * FROM gridprice_twin.marts.customers_masked LIMIT 5"
make twin-erasure-request CUSTOMER=C000002
```

On Databricks: `make catalogs`, `make ci-identity` and `make roles`, then `make deploy-dev`. The
erasure job's table update trigger needs its table first: `make erasure-tables ENV=dev` before
the job's first deploy ([ADR 0011](docs/adr/0011-gdpr-erasure-on-databricks.md)).
[RUNBOOK.md](RUNBOOK.md) covers what to do when something fails. `make help` lists every target.

## Decisions

25 architecture decision records in [`docs/adr/`](docs/adr/). The ones that explain the design
best:

- [0003](docs/adr/0003-auto-cdc-on-the-twin.md): no AUTO CDC on the twin
- [0004](docs/adr/0004-masked-objects-on-the-twin.md): UC OSS views run with the caller's rights,
  so masked objects are tables there
- [0013](docs/adr/0013-gdpr-erasure-on-the-twin.md): UC OSS refuses `REORG` and `VACUUM`, so the
  twin erases by rebuilding
- [0019](docs/adr/0019-the-twin-in-ci.md): the whole twin in CI
- [0021](docs/adr/0021-unity-catalog-on-databricks-vs-uc-oss.md): Unity Catalog on Databricks vs
  UC OSS
- [0022](docs/adr/0022-dagster-vs-airflow-on-the-twin.md): Dagster, not Airflow, on the twin
- [0023](docs/adr/0023-delta-and-uc-oss-vs-iceberg-and-polaris.md): Delta and UC OSS, not Iceberg and
  Polaris, so the twin matches production
- [0024](docs/adr/0024-declarative-pipelines-vs-notebooks-vs-airflow-and-dbt.md): declarative
  pipelines up to Gold, dbt for the marts, a Lakeflow Job around them
- [0025](docs/adr/0025-right-to-erasure-vs-time-travel.md): right to erasure vs time travel:
  delete, purge and `VACUUM` after 7 days, not crypto-shredding

## Layout

| Path | What's in it |
|---|---|
| `databricks.yml`, `resources/` | Bundle targets (dev, prod), the pipeline, the ingest and erasure jobs, schemas and Volumes |
| `src/gridprice/` | Ingestion, pipelines, the platform adapter, rules, the vault, erasure, SLOs |
| `orchestration/` | Dagster definitions for the twin |
| `dbt/` | The monthly bill, and the twin's masked tables |
| `governance/` | Masks, row filters and tags for Databricks; grants for UC OSS |
| `contracts/` | ODCS data contracts |
| `infra/` | Docker Compose for the twin; Databricks setup scripts |
| `docs/adr/`, `docs/results/` | Decision records; measurements |
| `spikes/` | Phase 1 spikes and Phase 4 probes, each behind a `make` target |

## Licence

[Apache 2.0](LICENSE)
