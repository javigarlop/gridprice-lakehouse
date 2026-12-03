# 0001: Start Bronze ingestion with a file arrival trigger

- **Status:** Accepted
- **Date:** 2026-11-28 (Phase 1, spike 5)

## Context

A GitHub Actions workflow fetches ENTSO-E day-ahead prices once a day and uploads them to the
Unity Catalog Volume `/Volumes/<catalog>/landing/raw/prices/`, one new
`run=<UTC time>/<zone>/<date>.parquet` folder per fetch. The Lakeflow pipeline `gridprice` then
loads them into Bronze with Auto Loader. Something has to start that pipeline after each upload.

The Databricks docs don't confirm that file arrival triggers work on Free Edition. They also
list three limits that matter here: overwriting a file with the same name does not start a run;
without file events the watched path can hold at most 10,000 files; and the path is checked on a
best-effort basis, about once a minute.

## Options

- **File arrival trigger on the prices folder.** The job starts when new files appear, without
  the uploader needing to know about Databricks jobs.
- **Cron schedule.** Simple, but the job runs whether or not files arrived, and a late fetch
  waits a full day.
- **The workflow starts the job** (`databricks bundle run`) after the upload. Reliable, but the
  CI identity then needs permission to run jobs, not only to write to the Volume.

## Spike results

Run on the dev target (`gridprice-ingest-dev`, job `268953912326227`) on 2026-11-28, with the
three price files for 2026-11-23 (ES, NL, DE_LU) uploaded the way the workflow uploads them.

| Test | Result |
|---|---|
| Works on Free Edition | **Yes.** Run `106904962544008`, trigger `FILE_ARRIVAL`, result `SUCCESS`. |
| Detects files two folders below the watched path | **Yes.** The upload to `run=20261128T162801Z/<zone>/` started it. |
| One upload of several files starts one run | **Yes,** with `wait_after_last_change_seconds: 60`. |
| Delay from upload to run start | **65 s** (upload 16:28:04 UTC, run 16:29:09 UTC): the 60 s quiet period plus about 5 s. The run took 52 s. |
| Data reaches Bronze | **Yes.** Pipeline update cause `JOB_TASK`; 288 rows from that run in `gridprice_dev.bronze.prices`. |
| Overwriting a file with the same name | **No run,** as documented. The file was overwritten at 16:31:48 UTC; no run by 16:35:32 UTC. |
| Files uploaded within a minute of the job being created | **No run.** An upload 43 s after the job was created did not start it; the trigger's first check apparently treated those files as already present. |

Two observations:

- **A missed trigger loses no data.** The upload that did not start a run was loaded by the next
  run anyway (288 rows from `run=20261128T162154Z`), because Auto Loader loads every file it has
  not processed yet, whatever started the run.
- **`trigger_state` is `null`** in the Jobs API response even while the trigger works, so it is
  not a sign of a broken trigger on Free Edition.

## Decision

Start Bronze ingestion with a **file arrival trigger** on `/Volumes/<catalog>/landing/raw/prices/`,
defined in `resources/ingest.job.yml`: one `pipeline_task` that runs the `gridprice` pipeline.

- `wait_after_last_change_seconds: 60` and `min_time_between_triggers_seconds: 60`, so one
  upload starts one run.
- `max_concurrent_runs: 1`.
- `pause_status: UNPAUSED` is set explicitly: the dev target's `trigger_pause_status: PAUSED`
  preset would otherwise pause it. Explicit settings win over the preset (checked after deploy).
- Each upload keeps going to a new `run=<UTC time>/` folder, never overwriting, and Silver keeps
  the latest delivery per MTU.

The fallback (the workflow runs `databricks bundle run ingest` after the upload) is not needed.

## Consequences

- No schedule to keep in step with the fetch: a late or re-run fetch is loaded about a minute
  after it lands.
- The upload workflow stays a plain Volume write; the CI identity needs no job permissions.
- The 10,000-file limit is far off: about 3 files a day under `prices/` is about 1,100 a year.
  Other sources (customers) go in their own folders, outside the watched path. If the limit gets
  close, move loaded files to an archive folder or turn on file events.
- A file uploaded while the job is being created, or overwritten in place, does not start a run.
  It is still loaded by the next run, so this delays data but does not lose it.
- The dev job also runs on manual test uploads to the dev Volume, which costs a short serverless
  pipeline update each time.

## Update (2026-12-03): watch `raw/`, not `raw/prices/`

The synthetic deliveries (tariffs, customers, meters, readings) land next to `prices/`, outside
the watched path, so a delivery was loaded only by the next price upload. On 2026-12-03 the
readings delivered at 08:01 UTC waited, because the 2026-12-02 price fetch had failed. The job
now watches `raw/`, so every delivery starts it.

- About 15 new files a day: up to 9 price files per scheduled fetch (3 zones, 3 days, each in a
  new `run=` folder) and 6 synthetic ones (a re-delivered day overwrites its file, which neither
  adds a file nor starts a run). The 10,000-file limit is about 2 years away; the earlier answer
  still applies (archive loaded files or turn on file events).
- Several uploads close together still start one run (`wait_after_last_change_seconds: 60`).

## References

- [Trigger jobs when new files arrive](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers)
- [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
