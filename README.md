# gridprice-lakehouse

A governed lakehouse for a fictional EU energy retailer. It joins real ENTSO-E day-ahead
electricity prices with synthetic smart-meter customers, and adds data contracts, PII masking,
a GDPR erasure flow and cost-per-run notes.

- **Production:** Databricks Free Edition (Lakeflow Declarative Pipelines, Delta Lake, Unity
  Catalog), deployed with Declarative Automation Bundles.
- **Open-source twin:** Delta Lake, Unity Catalog OSS, Spark and Dagster, run locally and in CI.

> **Status:** work in progress, at Phase 0 (setup).
> Numbers are added here only once they've been measured and committed.

All personal data is synthetic; see [PRIVACY.md](PRIVACY.md).

## Layout

| Path | What's in it |
|---|---|
| `databricks.yml`, `resources/` | Bundle targets (dev, prod), Lakeflow pipeline and jobs |
| `src/gridprice/` | Ingestion, pipelines, platform adapter, rules, erasure job |
| `orchestration/` | Dagster definitions for the twin |
| `dbt/` | Marts, contracts and unit tests |
| `governance/` | Grants and masking, for Databricks and for UC OSS |
| `contracts/` | ODCS data contracts |
| `infra/compose/` | Docker Compose for the twin |
| `docs/adr/` | Architecture decision records |

## Licence

[Apache 2.0](LICENSE)
