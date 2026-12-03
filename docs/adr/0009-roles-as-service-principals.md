# 0009: Governance roles are service principals on Databricks, not groups

- **Status:** Accepted
- **Date:** 2026-12-03 (Phase 4)

## Context

Phase 4 grants three roles different access to the same data:

| Role | Sees |
|---|---|
| `engineer` | Everything, PII included |
| `analyst` | Masked and per-country objects only; no PII |
| `auditor` | The erasure audit log, and the vault read-only |

In Unity Catalog the usual way to model a role is an **account-level group**: privileges are
granted to the group, and people are added to it. Free Edition has one workspace, one metastore
and **no account console or account-level APIs** (PLAN.md §11), so the question was whether a
group made in the workspace can receive Unity Catalog grants.

## Test

Run on 2026-12-03 against `gridprice_dev`:

| Step | Result |
|---|---|
| `databricks groups create --display-name gridprice-spike` | Created, id `2127967552171789` |
| ``GRANT USE CATALOG ON CATALOG gridprice_dev TO `gridprice-spike` `` | **FAILED**: `PRINCIPAL_DOES_NOT_EXIST: Could not find principal with name gridprice-spike` |
| ``SHOW GRANTS `gridprice-spike` ON CATALOG gridprice_dev `` | Same error |

The workspace API makes a **workspace-local group**, which Unity Catalog doesn't know.

A service principal made in the same workspace does work: `gridprice-ci` (ADR 0001, created by
`make ci-identity`) holds `READ_VOLUME` and `WRITE_VOLUME` on `gridprice_prod.landing.raw`, and
`USE CATALOG` on `gridprice_prod`.

### Queries as the analyst (2026-12-03, dev)

`make role-profile ROLE=analyst` gives the principal a 7-day OAuth secret in a local CLI profile;
`make sql-as ROLE=analyst SQL=...` runs SQL as it.

| Query | Result |
|---|---|
| Any query, before `make roles` granted SQL access | `This API is disabled for users without the databricks-sql-access or workspace-consume entitlements` |
| `current_user()`, `session_user()` | `4c62cca1-…` both: the application ID, not the display name |
| `is_account_group_member('users')` / `is_member('users')` | `false` / `true`: no account groups; workspace groups are visible to `is_member` only |
| Bill mart, before any data grant | `INSUFFICIENT_PERMISSIONS`: no `USE CATALOG` on `gridprice_dev` |
| Bill mart, after `USE CATALOG` + bundle grant `USE_SCHEMA, SELECT` on `marts` | 2 months × 2,000 bills |
| Gold | `INSUFFICIENT_PERMISSIONS`: no `USE SCHEMA` on `gridprice_dev.gold` |
| PII vault | `INSUFFICIENT_PERMISSIONS`: no `USE SCHEMA` on `gridprice_dev.pii` |

So a new principal sees nothing, the catalog grant alone shows nothing, and each schema is
opened on purpose. Error messages name the principal by display name, `current_user()` by ID.

### Queries as the engineer and the auditor (2026-12-03, dev)

The engineer holds `USE SCHEMA, SELECT, READ VOLUME` on each **catalog** (`make roles`), so it
inherits read access to every schema, table and volume, future ones included. The auditor holds
`USE_SCHEMA, SELECT` on the `pii` **schema** (bundle grant). Neither can write.

| Role | Query | Result |
|---|---|---|
| engineer | PII vault | 2,000 rows (prod: 2,000 too) |
| engineer | Gold / bill mart | 5,948,969 / 4,000 rows |
| engineer | `LIST` the landing Volume | Lists `raw/` |
| engineer | `CREATE TABLE` in `marts` | `PERMISSION_DENIED`: no `CREATE TABLE` on `gridprice_dev.marts` |
| auditor | PII vault / erasure list | 2,000 / 0 rows |
| auditor | Bill mart / Gold | `INSUFFICIENT_PERMISSIONS`: no `USE SCHEMA` on `marts` / `gold` |
| auditor | `CREATE TABLE` in `pii` | `PERMISSION_DENIED`: no `CREATE TABLE` on `gridprice_dev.pii` |

`SHOW GRANTS ON SCHEMA gridprice_dev.pii` lists the engineer's catalog grants as well, with
object type `CATALOG`: inherited grants show on every child object. A bundle owns the whole
grant list of a schema it manages, so a grant on `pii` made by hand would be removed on the
next deploy. Grants made on the catalog are not affected, because the bundle doesn't manage the catalog.

## Options

| | Workspace groups | Service principals, one per role | Grants to the one human user |
|---|---|---|---|
| Works in UC grants on Free Edition | No (test above) | Yes | Yes |
| Can be tested as the role | — | Yes: sign in with the principal's OAuth secret and run the query | No: the owner sees everything |
| Matches how a real team does it | Yes | Partly: a real setup grants to groups and puts people in them | No |

## Decision

- Each role is a service principal: `gridprice-engineer`, `gridprice-analyst`,
  `gridprice-auditor`, created by `make roles` (`infra/databricks/roles.sh`). Bundles have no
  service principal resource, so this works like `make catalogs` and `make ci-identity`: run
  once, safe to re-run.
- Grants, masks and row filters name the principal by its **application ID** (a UUID), as
  `gridprice-ci`'s grants do; the display name isn't a UC principal name.
- Mask and row-filter functions can't use `is_account_group_member()`: there are no account
  groups. They identify the caller by `current_user()`, which returns the principal's
  **application ID** (checked below), looked up in a role table rather than hard-coded UUIDs.
- The `governance-auditor` agent tests each role by signing in as its principal (OAuth
  machine-to-machine, a secret per role kept in the local CLI profile, never committed).
- On the twin, roles stay UC OSS users, as planned (ADR 0004).

## Consequences

- With an account (any paid workspace), the same grants should go to account groups, with
  people and principals as members; only the principal names in `governance/databricks/` change.
- The application IDs differ per workspace, so the governance SQL takes them as parameters,
  not literals.
- Each role needs the `databricks-sql-access` entitlement and `CAN_USE` on the warehouse
  before it can run any SQL; `make roles` grants both, with `USE CATALOG` on both catalogs
  (the catalogs are outside the bundle). Schema grants live in the bundle.
- Role secrets are short-lived (7 days, `make role-profile`) and stay in `~/.databrickscfg`;
  they're needed only to run the role-isolation tests.
- The spike group was deleted after the test.

## References

- [Manage groups](https://docs.databricks.com/aws/en/admin/users-groups/groups)
- [Unity Catalog privileges and securable objects](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges)
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [ADR 0004: masked objects on the twin](0004-masked-objects-on-the-twin.md)
