# 0002: Databricks Connect on Free Edition serverless

- **Status:** Accepted
- **Date:** 2026-11-28 (Phase 1, spike 1)

## Context

Silver and Gold code should be developed and tested from the laptop against real Unity Catalog
tables, without deploying the bundle for every change. Databricks Connect does that: local
PySpark code runs on remote Databricks compute. Free Edition has serverless compute only, and the
docs don't confirm that Databricks Connect works with Free Edition serverless.

The other half of this spike, a bundle with two targets on Free Edition, is already proven: dev
and prod deploy from the same `databricks.yml` (PR #4) and both run the Bronze ingestion job
([0001](0001-file-arrival-trigger.md)).

The CLI command `databricks environments setup-local --serverless-version <N>` sets up a local
uv environment for a serverless version: Python, a matching `databricks-connect`, and by default
a long list of version constraints that mirror the packages installed on that serverless version.

## Options

- **setup-local with constraints.** The local `.venv` mirrors serverless v5 package by package.
- **setup-local with `--no-constraints`.** Python 3.12 and `databricks-connect~=18.2.0` only;
  everything else resolves from the project's own pins.
- **No Databricks Connect.** Develop by deploying the bundle to dev and running the pipeline.
  Slow feedback (a deploy and a pipeline update per change).

## Spike results

Serverless environment **v5** (the latest LTS; v3 to v6 are published, v7 is not), profile
`gridprice`, on 2026-11-28. The test is `tests/test_connect.py` (`make test-databricks`): a
Spark job on serverless (`sum` over `range(1000)`) and a query on
`gridprice_dev.bronze.prices` through Unity Catalog.

| Test | Result |
|---|---|
| Databricks Connect runs Spark on Free Edition serverless | **Yes.** Both tests pass, with `DatabricksSession.builder.profile("gridprice").serverless(True)`. |
| Reads a Unity Catalog table | **Yes.** `gridprice_dev.bronze.prices` returns rows per bidding zone. |
| Time | **34.9 s** for the first session (serverless start); **6–7 s** on later runs. |
| setup-local with constraints | **Works, but fails the project's checks.** See below. |
| setup-local with `--no-constraints` | **Works,** with `pyarrow` pinned below 25. All checks pass. |

What the constraints did:

- **They apply to the whole project, not only to code that runs on Databricks.** v5 pins
  `pathspec~=0.10.3`, which conflicts with the dev tool `mypy>=2.4.1` (it needs
  `pathspec>=1.0`), so `uv` could not resolve until mypy was held below 2.
- **They pin runtime packages with known vulnerabilities.** `make audit` (pip-audit) found 21
  advisories in 4 packages: `urllib3` 2.3.0, `pyarrow` 21.0.0, `requests` 2.32.5 and
  `soupsieve` 2.10. Those packages are used by the ENTSO-E fetch, which runs on GitHub Actions,
  not on Databricks.

Without constraints, the one hard limit comes from Databricks Connect itself:
`databricks-connect` 18.2.x requires `pyarrow>=11,<25`. The project pins
`pyarrow>=23.0.1,<25` (23.0.1 fixes the advisory above).

**Databricks Connect also downgrades pandas, which changed the landing files.** It moved pandas
from 3.1.1 to 2.3.3. The ENTSO-E fetch wrote Parquet with `frame.to_parquet()` and no schema,
so the file format followed pandas: under pandas 2, `mtu_start_utc` became
`timestamp[ns, UTC]` instead of `timestamp[us, UTC]` (and `bidding_zone` `string` instead of
`large_string`). Bronze in prod had already inferred microseconds from earlier files, so the
next daily fetch could have broken it. The unit tests didn't catch it; a real fetch compared
with a file from main did. The fetch now writes with a fixed Arrow schema
(`entsoe.LANDING_SCHEMA`, checked by a unit test). A file fetched that way and uploaded to dev
(`run=20261128T170325Z`) was loaded by the triggered dev run `6743539070778` (`SUCCESS`): 288 rows,
0 in `_rescued_data`, `mtu_start_utc` still `timestamp`.

Installed versions after the decision: Python 3.12, `databricks-connect` 18.2.9 (bundles
PySpark 4.1.0), `pandas` 2.3.3, `pyarrow` 24.0.0, `mypy` 2.4.1, `pytest` 9.2.0, `urllib3` 2.8.0,
`requests` 2.34.2. `make check` passes: lint, mypy, unit tests (97.7% coverage), pip-audit
("No known vulnerabilities found") and gitleaks.

## Decision

Use **Databricks Connect 18.2 on serverless**, set up with
`databricks environments setup-local --serverless-version 5 --no-constraints`.

- `databricks-connect~=18.2.0` is a **dev** dependency: only local development and the
  `databricks`-marked tests need it.
- `[tool.databricks.environment] environment_version = "5"` records the target version.
- `pyarrow>=23.0.1,<25`: the upper bound is Databricks Connect's.
- Landing files are written with a fixed Arrow schema (`entsoe.LANDING_SCHEMA`), so their format
  no longer depends on the installed pandas or pyarrow version.
- Tests that need the workspace carry the `databricks` marker and run with
  `make test-databricks`; `make test` and CI skip them.

## Consequences

- Silver and Gold logic can be run from the laptop against real Unity Catalog tables, with a
  session that starts in about 7 s once serverless is warm.
- The local `.venv` does not mirror serverless v5 package by package. Version differences show
  up when code runs on serverless, so the `databricks`-marked tests are the check, not the local
  environment.
- The Lakeflow pipeline runs on the pipeline runtime (`channel: CURRENT`), not on serverless
  environment v5, so neither setup mirrors the pipeline's packages exactly. Pipeline code is
  checked by running the pipeline on dev.
- A Databricks Connect upgrade (18.3 or later) may move the pyarrow bound; re-run
  `setup-local --dry-run` when changing the serverless version.
- `setup-local` writes `pyproject.toml.bak` on every apply; it is git-ignored.

## References

- [Databricks Connect for Python](https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/)
- [Serverless environment versions](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/)
- [databricks/environments](https://github.com/databricks/environments): the published environment definitions that setup-local reads
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
