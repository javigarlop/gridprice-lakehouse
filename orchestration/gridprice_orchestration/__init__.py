"""Dagster definitions for the open-source twin.

Loaded by the dagster-code container (`dagster code-server start -m gridprice_orchestration`).
"""

import dagster as dg

from gridprice_orchestration.assets import twin_heartbeat
from gridprice_orchestration.pipeline import gridprice_pipeline, landing_sensor, pipeline_job

defs = dg.Definitions(
    assets=[twin_heartbeat, gridprice_pipeline],
    jobs=[pipeline_job],
    sensors=[landing_sensor],
)
