"""Dagster definitions for the open-source twin.

Loaded by the dagster-code container (`dagster code-server start -m gridprice_orchestration`).
"""

import dagster as dg

from gridprice_orchestration.assets import twin_heartbeat
from gridprice_orchestration.delivery import daily_delivery, delivery_job, synthetic_delivery
from gridprice_orchestration.pipeline import gridprice_pipeline, landing_sensor, pipeline_job

defs = dg.Definitions(
    assets=[twin_heartbeat, synthetic_delivery, gridprice_pipeline],
    jobs=[pipeline_job, delivery_job],
    schedules=[daily_delivery],
    sensors=[landing_sensor],
)
