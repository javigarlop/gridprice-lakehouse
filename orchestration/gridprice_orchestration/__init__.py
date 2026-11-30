"""Dagster definitions for the open-source twin.

Loaded by the dagster-code container (`dagster code-server start -m gridprice_orchestration`).
"""

import dagster as dg

from gridprice_orchestration.assets import twin_heartbeat
from gridprice_orchestration.bronze import bronze, bronze_job, landing_sensor

defs = dg.Definitions(
    assets=[twin_heartbeat, bronze],
    jobs=[bronze_job],
    sensors=[landing_sensor],
)
