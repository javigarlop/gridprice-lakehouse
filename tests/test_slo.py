"""The contracts' SLOs (ADR 0017): loading them, and judging query results, without Spark.

On the twin they run as Dagster asset checks (gridprice_orchestration.slo).
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row

from gridprice import slo as slo_module
from gridprice.slo import AVAILABILITY, COMPLETENESS, LATENCY, Slo, evaluate, load_slos

CONTRACTS = Path(__file__).parents[1] / "contracts"
NOW = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
LATENCY_SLO = Slo("readings_latency", LATENCY, "gold.consumption_cost", "mtu_start_utc", 34)
PRICES_SLO = Slo("prices_availability", AVAILABILITY, "silver.prices", "delivery_date", "15:00")
COMPLETE_SLO = Slo(
    "readings_completeness",
    COMPLETENESS,
    "gold.consumption_cost",
    "mtu_start_utc",
    99,
    custom={"settledAfterDays": 4, "windowDays": 7},
)


def _spark(rows: list[Row] | list[tuple[object, ...]]) -> MagicMock:
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = rows
    return spark


def _query(spark: MagicMock) -> str:
    return str(spark.sql.call_args.args[0])


def test_the_repo_contracts_define_the_three_slos() -> None:
    slos = {slo.id: slo for slo in load_slos(CONTRACTS)}

    assert set(slos) == {"readings_latency", "readings_completeness", "prices_availability"}
    assert slos["readings_latency"].table == "gold.consumption_cost"
    assert slos["readings_latency"].value == 34
    assert slos["readings_completeness"].custom == {"settledAfterDays": 4, "windowDays": 7}
    assert slos["prices_availability"].table == "silver.prices"
    assert slos["prices_availability"].column == "delivery_date"
    assert "15:00 UTC" in slos["prices_availability"].description


def _contract(folder: Path, sla: str, servers: str = "  - {server: twin, schema: gold}\n") -> None:
    (folder / "x.odcs.yaml").write_text(f"servers:\n{servers}slaProperties:\n{sla}")


def test_load_skips_what_datacontract_checks_and_refuses_unknown_properties(
    tmp_path: Path,
) -> None:
    _contract(tmp_path, "  - {id: f, property: freshness, value: 1, element: t.c}\n")
    assert load_slos(tmp_path) == []

    _contract(tmp_path, "  - {id: u, property: uptime, value: 1, element: t.c}\n")
    with pytest.raises(ValueError, match="unknown SLA property 'uptime'"):
        load_slos(tmp_path)


@pytest.mark.parametrize(
    ("element", "servers", "error"),
    [
        ("t.c", "  - {server: a, schema: gold}\n  - {server: b, schema: silver}\n", "2 schemas"),
        ("t.c; DROP", "  - {server: twin, schema: gold}\n", "not a plain name"),
    ],
)
def test_load_refuses_ambiguous_or_unsafe_contracts(
    tmp_path: Path, element: str, servers: str, error: str
) -> None:
    sla = f"  - {{id: l, property: latency, value: 1, element: '{element}'}}\n"
    _contract(tmp_path, sla, servers)
    with pytest.raises(ValueError, match=error):
        load_slos(tmp_path)


def test_latency_passes_within_the_hours_and_fails_after() -> None:
    # Newest MTU 2026-12-08 22:45 UTC, so it ended at 23:00: 11 hours before NOW.
    newest = int(datetime(2026, 12, 8, 22, 45, tzinfo=UTC).timestamp())
    spark = _spark([(newest,)])

    ok = evaluate(spark, "gridprice_twin", LATENCY_SLO, NOW)
    late = evaluate(spark, "gridprice_twin", LATENCY_SLO, datetime(2026, 12, 10, 9, 1, tzinfo=UTC))

    assert "max(unix_timestamp(mtu_start_utc)) FROM gridprice_twin.gold.consumption_cost" in (
        _query(spark)
    )
    assert ok.passed
    assert ok.metadata["hours"] == 11.0
    assert not late.passed
    assert "34.0 h ago" in late.summary


def test_latency_fails_on_an_empty_table() -> None:
    outcome = evaluate(_spark([(None,)]), "gridprice_twin", LATENCY_SLO, NOW)

    assert not outcome.passed
    assert outcome.summary == "gold.consumption_cost is empty"


@pytest.mark.parametrize(
    ("hour", "expected"),
    [(14, date(2026, 12, 9)), (15, date(2026, 12, 10))],
)
def test_availability_expects_tomorrow_from_the_cut_off(hour: int, expected: date) -> None:
    rows = [Row(bidding_zone=z, newest=date(2026, 12, 10)) for z in ("ES", "NL", "DE_LU")]
    outcome = evaluate(
        _spark(rows), "gridprice_twin", PRICES_SLO, datetime(2026, 12, 9, hour, tzinfo=UTC)
    )

    assert outcome.passed
    assert outcome.metadata["expected_day"] == str(expected)


def test_availability_names_stale_and_missing_zones() -> None:
    rows = [
        Row(bidding_zone="ES", newest=date(2026, 12, 10)),
        Row(bidding_zone="NL", newest=date(2026, 11, 29)),
        Row(bidding_zone="FR", newest=date(2026, 12, 10)),  # not ours: ignored
    ]
    outcome = evaluate(
        _spark(rows), "gridprice_twin", PRICES_SLO, datetime(2026, 12, 9, 16, tzinfo=UTC)
    )

    assert not outcome.passed
    assert outcome.summary == "DE_LU, NL lack 2026-12-10 (needed from 15:00 UTC)"
    assert outcome.metadata["newest_NL"] == "2026-11-29"
    assert outcome.metadata["newest_DE_LU"] == "None"


def test_completeness_checks_the_settled_window() -> None:
    rows = [Row(day=date(2026, 11, 29 + i), expected=96_000, actual=95_900) for i in range(2)]
    spark = _spark(rows)

    outcome = evaluate(spark, "gridprice_twin", COMPLETE_SLO, NOW)

    query = _query(spark)
    assert "sequence(DATE'2026-11-29', DATE'2026-12-05')" in query
    assert "LEFT JOIN gridprice_twin.silver.meters AS m" in query
    assert "count(m.meter_id) * 96" in query
    assert "cost_status <> 'meter_unknown'" in query
    assert outcome.passed
    assert outcome.metadata["worst_percent"] == 99.9


def test_completeness_fails_on_a_day_with_missing_readings() -> None:
    rows = [
        Row(day=date(2026, 12, 3), expected=191_000, actual=189_939),
        Row(day=date(2026, 12, 4), expected=191_000, actual=1_823),
        Row(day=date(2026, 12, 5), expected=0, actual=0),
    ]
    outcome = evaluate(_spark(rows), "gridprice_twin", COMPLETE_SLO, NOW)

    assert not outcome.passed
    assert outcome.summary == "2 of 3 days below 99%: 2026-12-04 0.95%, 2026-12-05 0.0%"
    assert outcome.metadata["worst_day"] == "2026-12-05"


def test_completeness_fails_without_any_day() -> None:
    outcome = evaluate(_spark([]), "gridprice_twin", COMPLETE_SLO, NOW)

    assert not outcome.passed
    assert "worst_day" not in outcome.metadata


def test_evaluate_refuses_unsafe_catalogs_and_naive_times() -> None:
    with pytest.raises(ValueError, match="not a plain catalog name"):
        evaluate(_spark([]), "x; DROP", LATENCY_SLO, NOW)
    with pytest.raises(ValueError, match="timezone-aware"):
        evaluate(_spark([]), "gridprice_twin", LATENCY_SLO, datetime(2026, 12, 9))  # noqa: DTZ001


def test_a_utc_day_has_96_mtus() -> None:
    assert slo_module.MTUS_PER_DAY == 96
