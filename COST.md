# Cost

What a daily run costs, on Databricks and on the open-source twin, and what drives it. Every
number comes from [docs/results/measurements-2026-12.md](docs/results/measurements-2026-12.md),
which names the run or query behind it. Prices are Databricks **list prices in USD**
(`system.billing.list_prices`, US East): Free Edition charges nothing, so they say what the same
work would cost on a paid workspace.

## In one table

| | Databricks (prod) | Twin (laptop) | Twin (CI) |
|---|---|---|---|
| One daily run | **2.18 DBU, $1.04** with the dbt task (1 run measured); 0.86–1.10 DBU, $0.30–0.39 without it | $0 | about 96 runner minutes per workflow run |
| Runtime | 5.6–6.7 min with dbt (2 runs); 2.0–4.1 min without | 11.3 min | 11.5 min per daily pipeline run |
| Memory | serverless, not visible | **3.0 GB peak**, 0.7 GB idle | runner has 7.7 GiB |
| Per day | **$0.39–0.69** on quiet days (1–2 runs) before dbt; about $1.04–2.07 with it (estimate) | | weekly, not daily |
| Data | 7.9M readings, 44 days, 1,999 customers | the same generator, its own days | 10 delivery days |

## Databricks

**A run** of the ingest job (COPY INTO, the vault, governance, the Bronze/Silver update, the
quarantine gate and condition, the Gold update, the erasure vacuum) used about 1 DBU of
serverless job and pipeline compute, both at $0.35 per DBU, until the dbt task joined it on
2026-12-11. On quiet days with 1–2 runs that was **$0.39–0.69 a day, about $12–21 a month** at list
price. **With the dbt task** the first measured run used **2.18 DBU, $1.04**: 0.77 DBU of job
compute (the Python tasks and the dbt CLI), 0.64 of pipeline and 0.78 of SQL warehouse. At 1–2
runs a day that would be about $1.04–2.07 a day, $31–62 a month (an estimate from that one run,
assuming each run pays its own warehouse start-up and idle; runs within 10 minutes share one).
Prod runs on every file arrival: the synthetic delivery, the price fetch and any re-upload. It
has had up to 5 file-arrival runs a day.

**What drives it:**

- **The small Python tasks.** Before dbt they used 41–61% of a run's DBUs, and each takes 0.4–0.7 min
  whatever it does: the governance task, which re-applies SQL that changes nothing, takes as long
  as the vault MERGE. That points to serverless start-up rather than work (start-up is not
  measured on its own). Merging small tasks would save some, not yet measured.
- **The Gold condition adds time.** Splitting the pipeline into two updates, so a condition can
  skip Gold after a bad delivery, made the job 3.7–4.1 min against 2.0–3.6 min before (2 runs,
  both before dbt; each update has its own start-up, the likely cause). The first two-update run,
  before dbt, used 0.90 DBU, inside the range of the one-update runs.
- **The SQL warehouse is twice the price.** Serverless SQL is $0.70 per DBU against $0.35 for
  jobs. It was the largest line over the project's first 20 days (49.4 of 94.5 compute DBUs), all
  of it run by hand (development, tests, and the prod marts built with `make dbt-prod`): until
  dbt joined the job on 2026-12-11, no job used the warehouse, and it used 0 DBU on the quiet
  days 12-05 to 12-07. Now it runs dbt once per job run, and it is **52% of a run's cost**:
  0.78 DBU, $0.54, for about one minute of queries (all 269 of them from the job). Most of the
  billed time is likely start-up and the 10-minute auto-stop idle after the last query (not
  measured on its own), so a shorter auto-stop is the likeliest saving, not yet measured. The
  dbt CLI itself adds an estimated 0.23–0.40 DBU of job compute (billing has no per-task split).
- **Storage is negligible.** 51 DSU over 20 days, $1.17 at list price. Bronze readings, the
  largest table, are 13.8 MB for 7.9M rows (zstd-compressed Parquet).
- **Predictive optimization** (Databricks' own OPTIMIZE and VACUUM) used 3.5 DBU, about $1.21,
  over the same period.

**Development cost the most.** Over 2026-11-22 to 2026-12-11 the workspace used 94.5 compute
DBUs, about $51 at list price. The prod ingest job and pipeline were 25.4 of them (27%), and that
includes deploys and runs by hand: on development days the prod job and its pipeline used up to
5.0 DBU, against 1.1–2.0 on a quiet day before dbt.

## The twin

**On a laptop** the twin is free. The default Compose stack (Unity Catalog OSS, Postgres, the
Dagster webserver, daemon and code server) needs **0.7 GB idle and 3.0 GB at peak** during a daily
run, measured as process memory per container (3.4 GB counting the page cache). It runs in a
4.1 GB Docker Desktop VM. Marquez (lineage) is an opt-in profile and adds to this when it is on.

The tight spot is the code server, where Spark runs in-process: its processes peaked at 2.41 GB
of its 2.68 GB (2.5 GiB) limit, 90%, with no OOM kill. Counting the page cache it reaches the
limit without an OOM kill, so the kernel is reclaiming cache there.

**In CI** the whole twin runs on a GitHub-hosted runner (2 CPUs, 7.7 GiB): a fresh catalog,
10 synthetic delivery days, a daily run, contracts, role tests, an erasure and the re-delivery
test. The latest run (48844432640) took 59.4 min wall and about 96 runner minutes across its two
parallel jobs; the daily pipeline run in it took 11.5 min. Earlier runs, with per-run row counts
since dropped, took 84 min wall (twin job up to 103). It runs weekly, on the `twin` label and by hand. The repository is private for now, so
those minutes count against GitHub Free's 2,000 a month; once it is public, standard
GitHub-hosted runners are free.

## GDPR erasure

Erasure costs time rather than money:

| | Request → verified | Request → old files deleted |
|---|---|---|
| Databricks prod | 7.0 min | 7.3 days |
| Databricks dev | 6.3–7.2 min | 7.9 days |
| Twin (laptop) | 16.9 min | at once (the twin rebuilds) |

"Verified" means the person is in no current table and no landing file. The old files that time
travel could still read are deleted by a VACUUM once the 7-day retention window has passed
(ADR 0016). Both measured vacuums were started by hand after the window; in normal operation the
next job run's `erasure_vacuum` task does it (not yet observed on a file-arrival run).

## At 10× the data (estimate, not measured)

Ten times the customers (20,000): about 1.8M readings a day instead of the measured 180,000.

- **Databricks:** Bronze loads only new files, so its cost grows with the daily volume. Silver and
  Gold are materialized views; whether Databricks refreshes them incrementally or rebuilds them
  in full at that size is not measured. The Python tasks, 41–61% of a run's DBUs before dbt and by their
  runtimes mostly fixed start-up, would likely change little (COPY INTO and the vault MERGE do
  grow with customers). The dbt marts are tables, rebuilt in full on every run, so the
  warehouse's query time grows with the data; today it is about a minute of the 0.78 DBU the
  warehouse bills per run. So the DBUs per run should grow by less
  than 10×, by an amount only a measurement can give.
- **Twin:** open-source `spark-pipelines` rebuilds Silver and Gold in full on every run, and the
  code server already uses 90% of its memory limit. It would need a larger limit, or tuned Spark
  memory, before 10× data.
- **CI:** the twin job now takes 59 min against the 120-minute timeout the workflow sets, and a
  daily twin run rebuilds Silver and Gold in full. At 10× data, CI would likely need fewer
  delivery days or a larger runner.
