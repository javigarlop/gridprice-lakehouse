# 0017: Freshness and completeness SLOs in the contracts, checked by Dagster

- **Status:** Accepted
- **Date:** 2026-12-09 (Phase 4)

## Context

PLAN.md Phase 4 asks for freshness and completeness SLOs as Dagster asset checks, and the §6
checklist for SLOs "written down and enforced". The only related checks so far were the dbt
test `costs_missing_only_on_known_price_gaps`, which already shows in Dagster as an asset check,
and Elementary's anomaly tests on Databricks.

The twin, checked on 2026-12-09:

- Gold's newest reading was 10 hours old.
- Silver's newest prices were for 2026-11-29: 10 days stale. On the twin, prices arrive only
  when someone runs `make twin-deliver`.
- **Four delivery days had never landed** (2026-11-30, 12-01, 12-05, 12-06), because the twin was
  down and Dagster doesn't catch up a missed schedule. Local days 11-29, 11-30, 12-04 and 12-05
  had about 20 meters' readings instead of about 1,990, from the late readings of later
  deliveries. Nothing had flagged it.

## Decision

Made with the project owner on 2026-12-09.

- **The SLOs live in the ODCS contracts,** as `slaProperties`, next to the schema the consumer
  reads. The checks read the numbers from there, so there's one definition, as with the PII
  classification (ADR 0015):

  | SLO | Contract | Rule |
  |---|---|---|
  | `readings_latency` | `gold_consumption_cost` | The newest MTU ended at most **34 h** ago |
  | `readings_completeness` | `gold_consumption_cost` | Each UTC day from 10 to 4 days ago has ≥ **99%** of 96 readings × meters installed that day |
  | `prices_availability` | `silver_prices` (new) | From **15:00 UTC**, every zone has the next day's prices |

  Why these numbers:
  - 34 h: the delivery at 06:30 UTC brings local day D-1, which stays the newest until 08:00 UTC
    on D+1, and a local day ends at 23:00 UTC (22:00 in summer).
  - 4 days: readings arrive up to 3 days late.
  - 15:00 UTC: the fetch runs at 13:30 UTC with up to two retries 10 minutes apart.
- **Property names that `datacontract test` ignores.** datacontract-cli 1.2.11 tests the
  `freshness` and `retention` SLA properties itself. A `freshness` SLA would fail
  `make contracts-dev`, since dev is delivered by hand. `latency` and `timeOfAvailability` are
  ODCS names, and `completeness` is our own; the CLI skips all three. Its window settings are
  custom properties (`settledAfterDays`, `windowDays`).
- **`gridprice.slo`** loads the SLOs and evaluates them with Spark SQL. It's plain PySpark,
  unit-tested in CI. Times go through epoch seconds, so the session time zone doesn't matter.
- **`gridprice_orchestration.slo`** has one `@multi_asset_check` with a check per SLO, on the
  asset of the table it names, using one Spark session. It runs in two ways:
  - after the pipeline, as a run of their own: the run-status sensor `slo_after_pipeline` starts
    `slo_job` when `pipeline_job` succeeds. At first they ran inside `pipeline_job`, but there
    the check step started a Spark driver next to the vault, dbt and grants steps, went past
    `dagster-code`'s 2.5 GiB limit, and failed with a refused py4j connection (run `552438b9`,
    2026-12-09). Now `max_concurrent_runs: 1` keeps them apart;
  - every hour at :15, in `slo_job`, which runs the checks only. A pipeline that stops never
    checks itself, so the schedule is what notices stale data.
- **Severity:** ERROR, except `prices_availability` on the twin, which is a WARN, since its
  prices are manual. The dagster-code container mounts `contracts/` read-only.

## Verified (twin, 2026-12-09, one-off run of `slo_job`)

| Check | Result |
|---|---|
| `readings_latency` | PASS: the newest MTU ended 10.2 h ago |
| `prices_availability` | FAIL (WARN): no zone has 2026-12-09 |
| `readings_completeness` | FAIL: 2026-11-29 1.11%, 11-30 5.35%, 12-03 94.94%, 12-04 0.97%, 12-05 5.45% |

The completeness failures are the four missing deliveries. 12-03 is a UTC day, so it includes
the first hour of local 12-04 (23:00 UTC is 00:00 CET), and that hour is missing.

## Consequences

- **The backfill fixed it.** The four missing delivery partitions were backfilled from
  `landing/synthetic`'s Partitions tab, the first real use of the backfill path from Phase 2. The
  hourly `slo_job` at 10:19 UTC then passed completeness: "7 days from 2026-11-29 to 2026-12-05
  at least 99%".
- **Databricks isn't checked by these.** There, the dbt completeness test (an error on prod) and
  Elementary's freshness and volume anomalies cover similar ground. Running `gridprice.slo` as a
  job task on prod would be a small addition.
- Completeness counts readings only against meters in `silver.meters`. A meter missing there
  would be invisible to it; `gold_keeps_every_reading` and the readings rules cover that side.
- A new SLO property name needs code in `gridprice.slo`. Loading the contracts fails on an
  unknown one, so it can't be silently ignored.
