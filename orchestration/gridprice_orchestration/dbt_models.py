"""The dbt project on the twin, as Dagster assets: the marts and the masked customer tables.

On Databricks the marts are built by ``make dbt-dev`` / ``make dbt-prod``; on the twin, dagster-dbt
runs ``dbt build --target twin`` in ``pipeline_job`` after Gold and the PII vault, so the marts and
the masked tables (ADR 0004) are as fresh as the pipeline. Each dbt model and seed is an asset,
keyed ``<schema>/<name>`` like the pipeline's assets, and each dbt source maps to the pipeline
asset that writes it (``gold/consumption_cost``, ``pii/customer_vault``, ``silver/...``), so the
asset graph runs from landing to the masked tables. dbt's tests on a model show as its asset checks.

The manifest is parsed when the code loads (``dbt parse``, a few seconds, no Spark session), so a
model change shows after a code reload. The dbt folder is mounted read-only: dbt writes its
target and logs under ``DBT_TARGET_PATH`` (/tmp, set in compose.yml), and its packages come from
the host (``make dbt-deps``), so ``dbt deps`` isn't run here.
"""

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

DBT_PROJECT = DbtProject(
    project_dir=Path("/opt/gridprice/dbt"),
    # Absolute, so the read-only project folder is never written to.
    target_path=Path("/tmp/dbt/target"),  # noqa: S108 - container scratch directory
    target="twin",
    install_deps=False,
)
DBT_PROJECT.preparer.prepare(DBT_PROJECT)


class TwinTranslator(DagsterDbtTranslator):
    """Asset keys ``<schema>/<name>``: a source's key is the pipeline asset that writes it."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        return dg.AssetKey([dbt_resource_props["schema"], dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:  # noqa: ARG002
        return "marts"  # every model and seed; pipeline_job selects dbt by this group


@dbt_assets(manifest=DBT_PROJECT.manifest_path, dagster_dbt_translator=TwinTranslator())
def gridprice_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    """``dbt build`` on the twin: seeds, models and their tests, in dbt's order."""
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=DBT_PROJECT)
