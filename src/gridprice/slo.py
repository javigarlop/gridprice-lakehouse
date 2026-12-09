"""Freshness and completeness SLOs: read from the ODCS contracts, checked against the tables.

The service levels are the contracts' ``slaProperties`` (ADR 0017), so the promise to consumers
and the check are one definition. Three properties are checked here:

- ``latency``: the newest MTU in ``element`` ended at most ``value`` hours ago.
- ``timeOfAvailability``: from ``value`` (HH:MM, UTC) each bidding zone has the next market day
  in ``element``; before it, today.
- ``completeness``: each UTC day of a window has at least ``value`` percent of its expected
  readings, 96 per meter installed that day (``silver.meters``). The window is ``windowDays``
  days ending ``settledAfterDays`` days ago (custom properties), so late readings are in.

datacontract-cli tests ``freshness`` and ``retention`` itself and ignores these three, so
``make contracts-dev`` isn't held to them (dev is delivered by hand).

Plain PySpark SQL, no Dagster: the twin's asset checks (``gridprice_orchestration.slo``) call
``evaluate``. Times go through epoch seconds, so the Spark session's time zone doesn't matter.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

from gridprice.silver.prices import MTU_MINUTES, ZONE_TIMEZONES

LATENCY, COMPLETENESS, AVAILABILITY = "latency", "completeness", "timeOfAvailability"
PROPERTIES = (LATENCY, COMPLETENESS, AVAILABILITY)
# Left to datacontract-cli (``make contracts-*``).
DATACONTRACT_PROPERTIES = ("freshness", "retention")
MTUS_PER_DAY = 24 * 60 // MTU_MINUTES  # a UTC day has no DST change
# Completeness counts the meters installed each day; Gold's meter_unknown readings belong to none.
METERS = "silver.meters"
_NAME = re.compile(r"[a-z_][a-z0-9_]*")


@dataclass(frozen=True)
class Slo:
    """One service level of a contract, on ``table`` (schema.table) and ``column``."""

    id: str
    property: str
    table: str
    column: str
    value: Any
    description: str = ""
    custom: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Outcome:
    passed: bool
    summary: str
    metadata: dict[str, Any]


def load_slos(folder: Path) -> list[Slo]:
    """The checked service levels of every contract in ``folder``."""
    slos = []
    for path in sorted(folder.glob("*.odcs.yaml")):
        doc = yaml.safe_load(path.read_text())
        schemas = {server["schema"] for server in doc.get("servers", [])}
        for sla in doc.get("slaProperties", []):
            if sla["property"] in DATACONTRACT_PROPERTIES:
                continue
            if sla["property"] not in PROPERTIES:
                raise ValueError(f"{path.name}: unknown SLA property {sla['property']!r}")
            if len(schemas) != 1:
                raise ValueError(f"{path.name}: servers name {len(schemas)} schemas, not one")
            table, column = sla["element"].split(".")
            (schema,) = schemas
            for name in (schema, table, column):
                if not _NAME.fullmatch(name):
                    raise ValueError(f"{path.name}: not a plain name: {name!r}")
            custom = {p["property"]: p["value"] for p in sla.get("customProperties", [])}
            slos.append(
                Slo(
                    id=sla["id"],
                    property=sla["property"],
                    table=f"{schema}.{table}",
                    column=column,
                    value=sla["value"],
                    description=" ".join(str(sla.get("description", "")).split()),
                    custom=custom,
                )
            )
    return slos


def evaluate(spark: SparkSession, catalog: str, slo: Slo, now: datetime) -> Outcome:
    """Check one service level on ``catalog``'s tables, as of ``now`` (timezone-aware)."""
    if not _NAME.fullmatch(catalog):
        raise ValueError(f"not a plain catalog name: {catalog!r}")
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    now = now.astimezone(UTC)
    if slo.property == LATENCY:
        return _latency(spark, catalog, slo, now)
    if slo.property == AVAILABILITY:
        return _availability(spark, catalog, slo, now)
    return _completeness(spark, catalog, slo, now)


def _latency(spark: SparkSession, catalog: str, slo: Slo, now: datetime) -> Outcome:
    newest = spark.sql(
        f"SELECT max(unix_timestamp({slo.column})) FROM {catalog}.{slo.table}"  # noqa: S608
    ).collect()[0][0]
    if newest is None:
        return Outcome(False, f"{slo.table} is empty", {"max_hours": slo.value})
    ended = datetime.fromtimestamp(newest, UTC) + timedelta(minutes=MTU_MINUTES)
    exact = (now - ended).total_seconds() / 3600
    passed = exact <= float(slo.value)  # rounded only for display: 34 h 1 min is late
    hours = round(exact, 1)
    summary = f"newest MTU ended {hours} h ago (at most {slo.value} h)"
    return Outcome(
        passed, summary, {"hours": hours, "max_hours": slo.value, "newest_end": ended.isoformat()}
    )


def _availability(spark: SparkSession, catalog: str, slo: Slo, now: datetime) -> Outcome:
    cutoff = time.fromisoformat(str(slo.value))
    expected = now.date() + timedelta(days=1 if now.time() >= cutoff else 0)
    rows = spark.sql(
        f"SELECT bidding_zone, max({slo.column}) FROM {catalog}.{slo.table} "  # noqa: S608
        "GROUP BY bidding_zone"
    ).collect()
    newest: dict[str, date | None] = dict.fromkeys(ZONE_TIMEZONES)
    newest.update({row[0]: row[1] for row in rows if row[0] in newest})
    late = sorted(zone for zone, day in newest.items() if day is None or day < expected)
    summary = (
        f"every zone has {expected}"
        if not late
        else f"{', '.join(late)} lack {expected} (needed from {slo.value} UTC)"
    )
    metadata = {
        "expected_day": str(expected),
        **{f"newest_{zone}": str(day) for zone, day in newest.items()},
    }
    return Outcome(not late, summary, metadata)


def _completeness(spark: SparkSession, catalog: str, slo: Slo, now: datetime) -> Outcome:
    settled, window = int(slo.custom["settledAfterDays"]), int(slo.custom["windowDays"])
    last = now.date() - timedelta(days=settled)
    first = last - timedelta(days=window - 1)
    start = datetime.combine(first, time(), UTC)
    end = datetime.combine(last + timedelta(days=1), time(), UTC)
    rows = spark.sql(f"""
        WITH days AS (
            SELECT explode(sequence(DATE'{first}', DATE'{last}')) AS day
        ),
        expected AS (
            SELECT d.day, count(m.meter_id) * {MTUS_PER_DAY} AS expected
            FROM days AS d
            LEFT JOIN {catalog}.{METERS} AS m
                ON m.installed_on <= d.day AND (m.removed_on IS NULL OR m.removed_on > d.day)
            GROUP BY d.day
        ),
        actual AS (
            SELECT date_from_unix_date(floor(unix_timestamp({slo.column}) / 86400)) AS day,
                   count(*) AS actual
            FROM {catalog}.{slo.table}
            WHERE {slo.column} >= timestamp_seconds({int(start.timestamp())})
              AND {slo.column} < timestamp_seconds({int(end.timestamp())})
              AND cost_status <> 'meter_unknown'
            GROUP BY 1
        )
        SELECT e.day, e.expected, coalesce(a.actual, 0) AS actual
        FROM expected AS e LEFT JOIN actual AS a ON a.day = e.day
        ORDER BY e.day
    """).collect()  # noqa: S608 - names are checked, dates and numbers are computed here
    percent = {str(row[0]): round(100 * row[2] / row[1], 2) if row[1] else 0.0 for row in rows}
    low = {day: pct for day, pct in percent.items() if pct < float(slo.value)}
    worst = min(percent, key=lambda day: percent[day]) if percent else None
    summary = (
        f"{len(percent)} days from {first} to {last} at least {slo.value}%"
        if percent and not low
        else f"{len(low)} of {len(percent)} days below {slo.value}%: "
        + ", ".join(f"{day} {pct}%" for day, pct in low.items())
    )
    metadata: dict[str, Any] = {"min_percent": slo.value, "window": f"{first} to {last}"}
    if worst is not None:
        metadata.update({"worst_day": worst, "worst_percent": percent[worst]})
    metadata.update({f"percent_{day}": pct for day, pct in percent.items()})
    return Outcome(bool(percent) and not low, summary, metadata)
