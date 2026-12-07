"""The twin's grants, reconciled after dbt in ``pipeline_job`` (ADR 0012).

Runs ``gridprice.governance.twin_grants`` (what ``make twin-grants`` runs) as the server's admin:
creates missing role users and makes the grants match ``governance/oss/grants.yml``. It runs
after dbt because the auditor's one grant is on a dbt table, ``marts.customers_masked``, which has
to exist first. Grants survive a table rebuild (ADR 0012), so after the first run this is
usually a no-op; it still catches a grants.yml change or a grant made by hand.
"""

from pathlib import Path

import dagster as dg

from gridprice.governance.twin_grants import admin, apply, load
from gridprice_orchestration.dbt_models import gridprice_dbt

GRANTS_FILE = Path("/opt/gridprice/governance/oss/grants.yml")


@dg.asset(
    key=["governance", "twin_grants"],
    deps=[gridprice_dbt],
    kinds={"unitycatalog"},
    group_name="governance",
)
def twin_grants(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Make the twin's role users and grants match ``grants.yml``."""
    made = apply(load(GRANTS_FILE), admin(), log=context.log.info)
    return dg.MaterializeResult(metadata={"grants_file": str(GRANTS_FILE), "changes": made})
