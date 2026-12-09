"""Dagster definitions for the open-source twin.

Loaded by the dagster-code container (`dagster code-server start -m gridprice_orchestration`).
"""

import dagster as dg

from gridprice_orchestration.assets import twin_heartbeat
from gridprice_orchestration.dbt_models import dbt_resource, gridprice_dbt
from gridprice_orchestration.delivery import daily_delivery, delivery_job, synthetic_delivery
from gridprice_orchestration.erasure import (
    erasure_job,
    erasure_verify_job,
    rebuild_after_erasure,
    verify_after_rebuild,
)
from gridprice_orchestration.governance import twin_grants
from gridprice_orchestration.pii import customer_vault
from gridprice_orchestration.pipeline import (
    gridprice_pipeline,
    landing_sensor,
    pipeline_job,
    slo_after_pipeline,
)
from gridprice_orchestration.slo import hourly_slo_checks, slo_checks, slo_job

defs = dg.Definitions(
    assets=[
        twin_heartbeat,
        synthetic_delivery,
        gridprice_pipeline,
        customer_vault,
        gridprice_dbt,
        twin_grants,
    ],
    asset_checks=[slo_checks],
    jobs=[pipeline_job, delivery_job, erasure_job, erasure_verify_job, slo_job],
    schedules=[daily_delivery, hourly_slo_checks],
    sensors=[landing_sensor, rebuild_after_erasure, verify_after_rebuild, slo_after_pipeline],
    resources={"dbt": dbt_resource},
)
