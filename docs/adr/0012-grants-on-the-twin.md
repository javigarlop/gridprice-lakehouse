# 0012: Grants on the twin: Unity Catalog OSS authorization with three test users

- **Status:** Accepted
- **Date:** 2026-12-04 (Phase 4)

## Context

On Databricks the three roles (ADR 0009) read different parts of the catalog: the engineer
everything, the analyst the marts, the auditor the masked vault. The twin needs the same roles,
with Unity Catalog OSS 0.7.0 grants. Spike 3 (ADR 0004) showed that UC OSS enforces grants on
its API once `server.authorization=enable` is set, but it granted on single tables only, on a
separate server. Before turning authorization on for the main twin, a probe answered what the
design depends on.

## Probe

`spikes/twin_grants/probe.py` (`make probe-twin-grants`), run on 2026-12-04 against the spike's
`uc-auth` server (authorization on, empty catalog). Test users `reader@…` and `engineer@…` with
tokens signed by `Mint.java` (ADR 0004); every object created with the server's admin token.

| Question | Result |
|---|---|
| `SELECT` on a schema: tables made **before** the grant | Readable |
| `SELECT` on a schema: tables made **after** the grant | Readable: schema grants are inherited by future tables, as on Databricks |
| `USE SCHEMA, SELECT` on the catalog | Every schema and table readable |
| A table's own `SELECT` after `CREATE OR REPLACE TABLE` (dbt's rebuild) | Kept: the grant list still holds it, and the reader sees the new rows |
| A table with no grant, in a schema with `USE SCHEMA` | Refused: HTTP 403 `Failed to load table` |
| `CREATE TABLE` without the privilege | Refused: HTTP 403 `Failed to create staging table` |
| `INSERT` with `SELECT` only | **Blocked, not refused**: no answer after 90 s (a first run was still retrying after 13 min) |
| Owner of a table the admin created | `admin` |
| The admin token | `sub: admin`, `type: SERVICE`, **no `exp`**: it never expires |
| The admin token after a restart | A **new** token: `etc/conf/token.txt` is rewritten at every start. The signing key (`private_key.der`, `key_id.txt`) is kept; it is made when the container is created |

**Why the INSERT hangs:** the twin's managed tables use catalog-managed commits. Delta writes
the data files, then asks UC to commit the new version. UC refuses, and Delta's commit client
(`UCCommitCoordinatorClient.commitImpl`, seen in a thread dump) sleeps and retries. The refusal
holds: no version is committed, so nobody reading through UC sees the rows. But the data files
stay in the table's folder, unreferenced, and the caller never gets an error.

## Decision

- **Authorization on for the main twin** (`server.authorization=enable`).
- **The server's config folder is a named volume** (`uc-conf`), so its signing key survives a
  container recreate, like the catalog database in `uc-db`. Without it, a recreated `uc` makes
  a new key and every token stops working.
- **The jobs use the admin token**, read from that volume when a container starts: Dagster's
  runs, `spark-pipelines`, dbt-spark, the smoke and contract tests, `twin-sql`. They own what
  they create, as the jobs do on Databricks. `spark-pipelines` ignores `--conf`, so the token is
  written into `spark-defaults.conf` (`infra/compose/spark/with-uc-token.sh`).
- **Roles are UC OSS users** (`engineer@gridprice.test`, `analyst@…`, `auditor@…`) with tokens
  signed by `Mint.java`. There's no identity provider locally; the grants don't depend on how a
  token was obtained.
- **Grants, mirroring Databricks where the twin allows it:**

  | Role | Databricks | Twin |
  |---|---|---|
  | engineer | `USE SCHEMA, SELECT` on the catalog | Same |
  | analyst | `USE SCHEMA, SELECT` on `marts` | Same; on the twin `marts` also holds the masked tables (`customers_masked`, `_es`, `_nl`, `_de`) |
  | auditor | `USE SCHEMA, SELECT` on `pii`, where column masks hide the PII | `USE SCHEMA` on `marts` and `SELECT` on `marts.customers_masked` only; `pii.erased_customers` once the twin's erasure flow exists |

  The auditor can't copy Databricks: the twin has no column masks, so `SELECT` on `pii` would
  show clear text. `customers_masked` holds the same masked values the auditor sees on
  Databricks. Rejected: a masked copy of the vault inside `pii`, which keeps the grant
  schema-shaped but adds one more masked table to refresh and erase from.

## Verified (2026-12-04, twin)

**Turning authorization on over the existing catalog didn't work.** The objects made while it
was off have no owner (`"owner": null` on the catalog and every schema). The admin could list
and read them, but creating the existing schema `smoke` got HTTP 403, not `ALREADY_EXISTS`:
UC checks the privilege before the name, and owning the metastore lets the admin create
catalogs, not act inside an ownerless one. Patching owners or granting the admin on every old
object was rejected (unclear whether UC OSS 0.7 can set an owner; grants don't give the
ownership a table rebuild needs). **The twin's catalog was rebuilt instead**: `uc-db` emptied
and the warehouse's table files deleted (catalog backed up first), then rebuilt from
`.twin/landing/`. Everything is now owned by `admin`.

| Check | Result |
|---|---|
| Anonymous REST call | HTTP 401 |
| `make twin-smoke` (Spark through the token in `spark-defaults.conf`) | Passed |
| `pipeline_job` (Bronze, Silver, Gold, vault; `spark-pipelines` and in-process Spark) | SUCCESS: Gold 6,525,010 readings (4,481,330 `ok`, 2,043,680 `price_missing`) |
| `make dbt-twin` | PASS=31 WARN=1 (the known price gaps), as before |
| `uc` recreated (new `Mint.java` mount) | Key kept in `uc-conf`; clients kept working |
| `make twin-grants` | 3 users; grants as in `grants.yml`; a second run changes nothing |
| Manual checks (`make twin-sql-as`) | Analyst reads the bills, vault refused; auditor reads `customers_masked`, bills refused; engineer reads the vault in clear text |
| `make test-twin-roles` | **21 passed**: 3 roles × 6 tables allowed or refused with HTTP 403, masked tables with no clear name, email or date of birth, vault and masked copy the same size |

## Audit (2026-12-08): role sessions could read the admin token

The `governance-auditor` (Phase 4 exit gate) found two ways around the grants on the twin.

- **Leak A, fixed: the admin token as a file.** `make twin-sql-as` ran in the `spark` service
  and `make test-twin-roles` in `dagster-code`. Both mount `uc-conf` for the jobs, so a role
  session could read `/twin/uc-conf/token.txt`. As the analyst, `SELECT * FROM
  text.\`/twin/uc-conf/token.txt\`` returned the admin token. A new session with it read all 1,999
  vault rows in clear. **Fix:** role sessions run in their own services, `spark-role` and
  `python-role` (`infra/compose/compose.yml`), which don't mount `uc-conf`. `UC_TOKEN_FILE`
  points to a missing file, so `with-uc-token.sh` refuses to start without a role's `UC_TOKEN`.
  The jobs keep the admin token.
- **Leak B, accepted: the table files by path.** The warehouse is still mounted in role
  sessions, **read-write**. UC OSS vends no credentials for local files, so Spark reads even a
  granted table from the disk itself. With it, the analyst read the vault's Parquet files
  directly (2,000 rows, unmasked; it needs the table's ID, which it can find by listing the
  folder). A role could also change or delete table files and Delta logs, and the streaming
  checkpoints under `_pipelines/`, which would make the admin pipelines skip or replay data. This is the
  catalog-level limit below, now shown from a role session. On Databricks the files sit in cloud
  storage that only the platform can read. **Accepted:** the twin proves what the catalog allows
  through its API (Spark through UC, REST, DuckDB), not what the disk allows.

**Verified (2026-12-08):**
- In `spark-role` as the analyst, the token read fails with `PATH_NOT_FOUND …
  /twin/uc-conf/token.txt`, and `marts.customers_masked` is still readable (1,998 rows).
- `spark-role` without `UC_TOKEN` refuses to start.
- `make test-twin-roles`: **40 passed**. That adds a check that `/twin/uc-conf` is absent and
  that the session's default token is a role's, plus a token-read attempt as each of the 4 roles.

**A second audit (2026-12-08, after Leak A's fix)** found no way to the admin token or another
role's token. It tried the mounts, the environment, `/proc`, the Spark config, the Docker socket,
forged tokens, and UC's credential and SCIM APIs. It found two more routes around the grants:

- **Leak C, fixed: the shared Ivy cache.** The `ivy-cache` volume holds the Delta and UC jars that
  every Spark session loads. It was mounted read-write in the role services and in the jobs'
  containers. A role could replace a jar, and the next admin run would run the role's code with
  the admin token. **Fix:** the role services have their own cache, `ivy-cache-role`.
- **Leak D, fixed: Dagster and Postgres on the same network.** From a role session, Dagster's
  webserver (GraphQL, no login), its code server and Postgres were reachable. A role could launch
  or stop admin jobs and read their logs; the logs held no PII, only customer IDs. **Fix:** the
  role services are on their own network, `role`, which only `uc` shares with them.

**Verified (2026-12-08):**
- `tests/test_twin_compose.py` (in CI, 8 passed): the role services mount neither `uc-conf` nor
  `ivy-cache`, have no admin token file to fall back on, and are only on `role`. Only `uc` shares
  that network, and no job mounts `ivy-cache-role`.
- A file written to the cache from `spark-role` doesn't appear in `dagster-code`'s cache.
- `make test-twin-roles`: **44 passed**. The new tests: from a role session, `postgres`,
  `dagster-webserver` and `dagster-code` don't resolve, and `uc` is reachable.
- `make twin-smoke` (admin Spark, default network) passed after `uc` was recreated.

**A third audit (2026-12-08, after Leaks C and D's fix)** confirmed Leaks A and C closed, and
Dagster and Postgres unreachable inside Docker. But Leak D had a way around the fix:

- **Leak D through the laptop, fixed.** On Docker Desktop, any container reaches the ports the
  laptop publishes on `127.0.0.1`, through `host.docker.internal` (192.168.65.254), whatever its
  networks. From a role session, Dagster's webserver (3000) answered, and so would a run's Spark
  UI (4041), with its kill links. The laptop's own Postgres servers (5432, 5433) were reachable
  too. **Fix:** the `role` network is `internal`, with no route out. Spark then can't download
  its packages there, so a separate `role-cache` service fills `ivy-cache-role` when it's empty
  (`make twin-role-cache`, run before `twin-sql-as` and `test-twin-roles`). It has its own
  network to Maven Central, no token, no warehouse, and runs no role code.

**Verified (2026-12-08):**
- `tests/test_twin_compose.py`: **10 passed**. New: `role` is `internal`, and `role-cache`
  mounts only the Spark config and the role cache, on a network nothing else shares.
- `make test-twin-roles`: **49 passed**. New: from a role session, `host.docker.internal` and
  192.168.65.254 are unreachable on 3000, 4041, 8090, 5432 and 5433.
- Offline from the cache, `make twin-sql-as ROLE=analyst_es` reads `customers_masked_es` (ES 798).
- On an empty volume, the warm-up downloaded 44 jars; a second run skipped in 0.3 s.
- `make twin-heartbeat` (admin, through `uc`) succeeded after the change.
- **Applying it:** Compose recreated the `role` network but started `uc` with the old network's
  ID (`network … not found`). `docker compose rm -sf uc` and `make twin-up` fixed it. `uc` then
  wrote a new admin token, but `dagster-code` wasn't restarted (despite `restart: true`), so
  it was restarted by hand. After a change to `uc`, check that `dagster-code` restarted too.

**A fourth audit (2026-12-08, after the internal network)** found the `role` network sealed: from
a role session only `uc:8080` answers, with no route to the laptop, the internet or the admin
containers. Raw frames sent through `uc` were dropped. Leaks A and C stayed closed, and row
filters held. One new route went through the cache filler:

- **Leak E, fixed: poisoning the role cache.** `role-cache` is online, and through Docker Desktop
  it reaches the laptop's ports, Dagster's UI among them. It resolved its packages from
  `ivy-cache-role`, which the role sessions can write. A role could replace a jar in `cache/` and
  empty `jars/`. The operator's next `make twin-sql-as` or `test-twin-roles` would then run
  `role-cache`, which loaded the jar and ran the role's code online. The auditor reproduced it on
  a copy of the volume: the planted code got HTTP 200 from Dagster's `/server_info`. **Fix:**
  `role-cache` resolves into a fresh `/tmp/ivy` and only copies `jars/` and `cache/` out, so it
  never loads anything a role wrote. A role can still plant a jar so that `role-cache` skips, but
  that only breaks the role's own offline sessions.
- **Also fixed:** `python-role` shared the Dagster services' build settings, so running it could
  rebuild and retag the image that `dagster-code` runs. It now names the image and never builds
  (`pull_policy: never`).

**Verified (2026-12-08):**
- `tests/test_twin_compose.py`: **12 passed**. New: `role-cache` resolves into `/tmp/ivy`, never
  the shared cache, and `python-role` has no build settings.
- `make test-twin-roles`: **49 passed**. `make twin-up` recreated nothing.

**A fifth audit (2026-12-08) found no FAIL.** It replayed Leak E against the fix with a jar that
runs code when Spark starts. A control run, with the jar forced onto the classpath, reached
Dagster (HTTP 200), so any load would have been seen. It tried four ways to plant the jar:
1. Every cached jar replaced and `jars/` emptied: `role-cache` refilled cleanly from Maven Central,
   and the planted code never ran.
2. Symlinks for `jars/` and `cache/`: removed and replaced, never read.
3. A planted `ivysettings.xml`, `local/` and a poisoned repository: ignored, since Spark sets Ivy
   up itself from `spark.jars.ivy=/tmp/ivy`.
4. A real `.jar` left in `jars/`: `role-cache` skipped and loaded nothing (the accepted residual).

An offline role session resolved its packages from a refilled cache. The `role` network
reached only `uc:8080`, no role container held another token, and the test suites passed
(12 and 49). **Verdict: the twin passes role isolation and row filters for the Phase 4 exit
gate, at the catalog level, with Leak B accepted.**

## Consequences

- **An older twin must be rebuilt once**: a catalog made before this change has no owners,
  and the jobs can't write to it. `make twin-down`, remove the `uc-db` volume and the table
  files under `.twin/warehouse/`, then `make twin-up` and run the pipeline and dbt again.

- **A job running as the wrong identity hangs instead of failing.** Every twin job that writes
  must have a timeout, as `spark-pipelines` runs already do (`gridprice_orchestration.pipeline`).
- **Clients read the token once, at container start.** If `uc` is recreated with a new key,
  the containers using it must restart too (`depends_on … restart: true`). Restarting
  `dagster-code` kills a run in progress.
- **Catalog-level isolation only**, as ADR 0004 says (and Leak B above shows): any process that can see
  `.twin/warehouse/` reads the files without a grant. A refused write can still leave files
  there. README, CV and `governance-auditor` claims about the twin must say this.
- **Table grants on dbt models survive rebuilds**, and schema grants reach new tables, so no
  re-grant step is needed after dbt. The grants are applied idempotently through the REST API.

## References

- [Unity Catalog OSS: authorization](https://docs.unitycatalog.io/server/auth/)
- [ADR 0004: masked objects on the twin](0004-masked-objects-on-the-twin.md)
- [ADR 0009: roles as service principals](0009-roles-as-service-principals.md)
