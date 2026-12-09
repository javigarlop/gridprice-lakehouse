"""Declared OpenLineage events for the twin's declarative pipeline (ADR 0018).

The OpenLineage Spark listener sees what a Spark Declarative Pipelines flow writes, not what it
reads: in Marquez, Silver and Gold had no inputs and Bronze no events at all. So after each
pipeline run the twin sends one ``COMPLETE`` event per table, with the inputs the pipeline code
declares (``gridprice_orchestration.pipeline``'s asset graph). These edges are declared, not
observed; each job says so in its documentation facet.

Tables are named as the listener names them, ``gridprice_twin.<schema>.<table>`` in the
``unitycatalog://uc:8080`` namespace, so Marquez joins them to the datasets the listener and dbt
reported. Landing folders are ``file`` datasets.

Plain HTTP with the standard library: no OpenLineage client in the image.
"""

from __future__ import annotations

import json
import urllib.request
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

UC_NAMESPACE = "unitycatalog://uc:8080"
FILE_NAMESPACE = "file"
JOB_NAMESPACE = "gridprice_twin"
LANDING_PREFIX = "landing:"
PRODUCER = "https://github.com/javigarlop/gridprice-lakehouse/tree/main/src/gridprice/lineage.py"
RUN_EVENT_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
DOCUMENTATION_SCHEMA = (
    "https://openlineage.io/spec/facets/1-0-1/DocumentationJobFacet.json"
    "#/$defs/DocumentationJobFacet"
)
DECLARED = (
    "Declared lineage: the inputs the pipeline code declares, sent after the run, because the "
    "OpenLineage Spark listener doesn't see what a declarative pipeline flow reads (ADR 0018)."
)


def dataset(catalog: str, name: str, landing_root: str) -> dict[str, str]:
    """``schema.table`` as a Unity Catalog dataset; ``landing:<folder>`` as a landing folder."""
    if name.startswith(LANDING_PREFIX):
        folder = name.removeprefix(LANDING_PREFIX)
        return {"namespace": FILE_NAMESPACE, "name": f"{landing_root}/{folder}"}
    return {"namespace": UC_NAMESPACE, "name": f"{catalog}.{name}"}


def declared_events(
    catalog: str,
    inputs: Mapping[str, Sequence[str]],
    now: datetime,
    landing_root: str,
    new_run_id: Callable[[], str] = lambda: str(uuid.uuid4()),
) -> list[dict[str, Any]]:
    """One COMPLETE event per output table (``schema.table`` -> its declared inputs)."""
    event_time = now.isoformat()
    return [
        {
            "eventType": "COMPLETE",
            "eventTime": event_time,
            "producer": PRODUCER,
            "schemaURL": RUN_EVENT_SCHEMA,
            "run": {"runId": new_run_id()},
            "job": {
                "namespace": JOB_NAMESPACE,
                "name": f"spark_pipelines.{output}",
                "facets": {
                    "documentation": {
                        "_producer": PRODUCER,
                        "_schemaURL": DOCUMENTATION_SCHEMA,
                        "description": DECLARED,
                    }
                },
            },
            "inputs": [dataset(catalog, source, landing_root) for source in sources],
            "outputs": [dataset(catalog, output, landing_root)],
        }
        for output, sources in inputs.items()
    ]


def send(url: str, events: Iterable[Mapping[str, Any]], timeout: float = 5.0) -> int:
    """POST each event to ``<url>/api/v1/lineage``; returns how many were sent."""
    endpoint = f"{url.rstrip('/')}/api/v1/lineage"
    if not endpoint.startswith(("http://", "https://")):
        raise ValueError(f"not an HTTP URL: {url!r}")
    sent = 0
    for event in events:
        request = urllib.request.Request(  # noqa: S310 - the scheme is checked above
            endpoint,
            data=json.dumps(event).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=timeout):  # noqa: S310
            sent += 1
    return sent
