# Runbook

What to do when something goes wrong, on the twin (`infra/compose`, Dagster) and on Databricks
(`gridprice-<env>` jobs, profile `gridprice`). Each case gives the symptom, where to look, the
usual causes and how to recover, with the ADR that explains why it works this way.

All data is synthetic except the ENTSO-E prices ([PRIVACY.md](PRIVACY.md)).

| Case | First place to look |
|---|---|
| [1. The pipeline failed](#1-the-pipeline-failed) | Dagster run (twin), job run and pipeline events (Databricks) |
| [2. Data is late](#2-data-is-late) | `slo_job` checks; the `fetch-prices` and `generate-synthetic` workflows |
| [3. Quarantine spike](#3-quarantine-spike) | `silver.<dataset>_quarantine`, `_rejections` |
| [4. An erasure missed its SLA](#4-an-erasure-missed-its-sla) | `make erasure-audit` / `make twin-erasure-audit` |

**No alerting yet.** The Databricks jobs have no failure notifications, and nothing alerts on a
quarantine spike. Failures show in the Dagster UI, the Databricks Jobs UI and the SLO checks.
Run through this list when one of them is red.

## How things run

- **Twin:** `landing_sensor` starts `pipeline_job` when a delivery lands in the twin's landing
  folder and has been quiet for 30 s: Bronze, Silver, Gold (three `spark-pipelines` runs, ADR 0008),
  the vault, dbt (tests as asset checks), grants. Then `slo_job` checks the SLOs (ADR 0017), and
  again every hour at :15. One run at a time (`max_concurrent_runs: 1`).
- **Databricks:** a file arrival trigger on `/Volumes/gridprice_<env>/landing/raw/` starts
  `gridprice-ingest-<env>`: `bronze_customers` (COPY INTO), `pii_vault`, `governance`, the
  pipeline `gridprice-<env>`, `erasure_vacuum` (ADR 0001). The dev target's triggers are paused.
- **Deliveries:** GitHub Actions `fetch-prices` (13:30 UTC, retried by `retry-fetch-prices`) and
  `generate-synthetic` (06:30 UTC, last 3 days). GitHub may run schedules late or skip them.

## 1. The pipeline failed

**Symptom:** a failed `pipeline_job` run in Dagster (http://localhost:3000), or a failed
`gridprice-ingest-<env>` run.

**Where to look**

- Twin: the run's page in Dagster. The pipeline step logs the end of each `spark-pipelines`
  output (`twin.<layer>.spark-pipeline.yml:`); a failed asset check names the dbt test.
  `make twin-logs SERVICE=dagster-code` for the container.
- Databricks: the run in the Jobs UI, then the pipeline's event log. The CLI's
  `pipelines list-pipeline-events` drops the details (data quality metrics, error text); use
  `databricks api get /api/2.0/pipelines/<pipeline_id>/events -p gridprice`.

**Usual causes**

| Cause | Sign | Fix |
|---|---|---|
| Out of memory on the twin | `spark-pipelines run of … timed out after 1800 s and was killed`, or the container restarted | Nothing else running on the twin (one run at a time, no Marquez); rerun with `make twin-pipeline` |
| Code server restarted mid-run | Run stuck in STARTED, or failed with Silver ahead of Gold (`gold_keeps_every_reading` FAIL) | Mark it failed in the UI, then `make twin-pipeline`. Before restarting `dagster-code`, check no run is STARTED |
| A dbt test failed | Failed ERROR asset check in `pipeline_job` | Read the test, fix the model or the data; `make dbt-twin` to retry dbt alone |
| COPY INTO failed (Databricks) | `bronze_customers` failed | The pipeline still runs (`ALL_DONE`); Silver uses the previous customers snapshot. Fix and rerun the task |
| Deployed from a stale branch (Databricks) | A schema or table vanished after `make deploy-dev` | Deploy from a branch that contains every merged resource; rebuild the vault with `--only pii_vault` |

**Recover**

- Twin: `make twin-pipeline`. Silver and Gold are rebuilt from Bronze on every run, so a rerun
  is safe and idempotent (ADR 0008).
- Databricks: `databricks bundle run ingest -t <env> -p gridprice` (all tasks), or
  `--only <task>` for one.

## 2. Data is late

**Symptom:** an SLO check fails in `slo_job` (ADR 0017, thresholds in the contracts'
`slaProperties`):

| SLO | Threshold | Severity on the twin |
|---|---|---|
| `readings_latency` | newest reading ≤ 34 h old | ERROR |
| `readings_completeness` | ≥ 99% of expected readings per UTC day, 10 to 4 days ago | ERROR |
| `prices_availability` | next day's prices by 15:00 UTC | WARN |

**Where to look**

1. Did the delivery run? `gh run list --workflow generate-synthetic.yml` and
   `gh run list --workflow fetch-prices.yml`. GitHub runs schedules late, and sometimes not
   at all.
2. Did it land? The twin's landing folder (`.twin/landing/raw/`), or
   `databricks fs ls dbfs:/Volumes/gridprice_<env>/landing/raw/<dataset>/ -p gridprice`.
3. Did the load run after it? The sensor's ticks in Dagster, or the trigger's runs in the Jobs UI.

**Usual causes and fixes**

- **ENTSO-E refused or was down** (403 on 2026-12-01): `retry-fetch-prices` retries a scheduled
  fetch once. Otherwise rerun the workflow by hand, or `make fetch-prices DATE=<day>` and deliver.
- **The twin was down** when a delivery was due (four days missed in Nov–Dec 2026): nothing
  catches up on its own.
  Generate the missing days (`make generate DATE=<first day> DAYS=<n>`), then
  `make twin-deliver`; the sensor loads them.
- **A delivery to Databricks failed:** `make upload-synthetic-dev DATE=<day> DAYS=<n>`. It
  leaves erased customers out (see case 4).
- **Known price gaps** (days ENTSO-E never published) are listed in the dbt seed
  `known_price_gaps`; they cost as `price_missing`, not a failure.

## 3. Quarantine spike

**Symptom:** many more rows than usual in a `silver.<dataset>_quarantine` table, or bills with
`is_complete = false`.

Silver keeps the rows that pass every rule and quarantines the rest, with the names of the rules
each row breaks in `_rejections` (`src/gridprice/rules/silver.yml`). Gold never sees a
quarantined row; a reading whose meter, contract, tariff or price is missing gets a
`cost_status` other than `ok` instead.

On Databricks the ingest job also guards Gold: when more than `quarantine_max_pct` (1%) of the
newest delivery's readings are quarantined, the `gold_allowed` condition is false and the `gold`
task shows as skipped. The run still succeeds, and `gold.consumption_cost` keeps the previous
run's rows. The `quarantine_gate` task's output gives the day and the share. Once the cause is
fixed, the next delivery (or `databricks bundle run ingest`) refreshes Gold again.

**Where to look:** which rules, and how many rows:

```sql
SELECT rule, count(*) AS rows
FROM gridprice_prod.silver.readings_quarantine
LATERAL VIEW explode(_rejections) AS rule
GROUP BY rule ORDER BY rows DESC
```

On the twin: `make twin-sql Q="…"` (catalog `gridprice_twin`); on Databricks:
`infra/databricks/query.sh "…"`. Then compare with `count(*)` from `silver.readings`.

**Usual causes**

| Rule | Likely cause |
|---|---|
| `meter_known`, `customer_known`, `tariff_known` | A reference file (meters, customers, tariffs) is late or missing for that day |
| `consumption_not_spike` | A meter fault, or a unit change in the source |
| `day_complete`, `mtu_in_delivery_day`, `resolution_known` | ENTSO-E changed the resolution or published a partial day |
| `price_plausible` | A real extreme price, or a bad value; check the ENTSO-E transparency platform |

**Fix:** a correction is a re-delivery. Deliver the corrected or missing file; Silver keeps the
newest delivery per key and drops the old row, so nothing has to be deleted by hand
(re-delivery test, `make test-twin`).

## 4. An erasure missed its SLA

GDPR gives a month to answer an erasure request (Art. 12(3)). Measured from request to verified:
**about 7 min on Databricks** (dev 7.2, prod 7.0), **about 17 min on the twin** (ADR 0011,
ADR 0013). Old file versions are VACUUMed 7 days later (ADR 0016).

**Where to look:** `make erasure-audit ENV=<env>` or `make twin-erasure-audit`. The audit is
append-only; each request should reach `erased`, then `verified`, then (Databricks) `vacuumed`.

| Stuck at | Cause | Fix |
|---|---|---|
| Request, no job run | The table update trigger missed it (seen once, 15 s after the job was created) | `make erasure-request ENV=<env> CUSTOMER=<id>` again, or `databricks bundle run erasure -t <env> -p gridprice` |
| `erased`, not `verified` | The rebuild failed (`recompute` on Databricks, `pipeline_job` on the twin) | Fix as in case 1; then `make twin-erasure-verify` on the twin, or rerun the job's `verify` task |
| `verify` failed | The person is still somewhere: it names the table or landing file | Read which; a new delivery that still holds them means the generator didn't get the erased list (`landing/control/erased_customers.txt`) |
| `verified`, not `vacuumed` after 7 days | The ingest job hasn't run since (it runs `erasure_vacuum`) | `databricks bundle run ingest -t <env> -p gridprice --only erasure_vacuum` |

Until the VACUUM, time travel can still reach the person's old rows in Bronze (ADR 0016). Tables
with a row filter or masks refuse time travel even to the owner.

## References

- ADR 0001 file arrival trigger, 0008 Bronze then Silver on the twin, 0011 and 0013 erasure,
  0016 VACUUM after erasure, 0017 SLOs, 0019 the twin in CI (`docs/adr/`)
- [SECURITY.md](SECURITY.md), [PRIVACY.md](PRIVACY.md)
