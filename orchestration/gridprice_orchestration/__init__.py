"""Dagster definitions for the open-source twin.

Loaded by the dagster-code container (`dagster code-server start -m gridprice_orchestration`).
"""

import dagster as dg

from gridprice_orchestration.assets import twin_heartbeat

defs = dg.Definitions(assets=[twin_heartbeat])
