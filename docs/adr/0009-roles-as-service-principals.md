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
- Mask and row-filter functions test membership with `is_account_group_member()` where a group
  would be used. For a service principal they compare `current_user()` with the application ID
  instead. Which of the two works is checked in the masks step.
- The `governance-auditor` agent tests each role by signing in as its principal (OAuth
  machine-to-machine, a secret per role kept in the local CLI profile, never committed).
- On the twin, roles stay UC OSS users, as planned (ADR 0004).

## Consequences

- With an account (any paid workspace), the same grants should go to account groups, with
  people and principals as members; only the principal names in `governance/databricks/` change.
- The application IDs differ per workspace, so the governance SQL takes them as parameters,
  not literals.
- Three more OAuth secrets to rotate if they're created; they're needed only to run the
  role-isolation tests.
- The spike group was deleted after the test.

## References

- [Manage groups](https://docs.databricks.com/aws/en/admin/users-groups/groups)
- [Unity Catalog privileges and securable objects](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges)
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [ADR 0004: masked objects on the twin](0004-masked-objects-on-the-twin.md)
