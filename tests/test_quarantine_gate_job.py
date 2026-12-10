"""The quarantine_gate task's output, without Spark; the share itself is tested in tests/spark."""

from datetime import date
from unittest.mock import MagicMock

from gridprice.jobs import quarantine_gate
from gridprice.silver.quarantine_gate import QuarantineShare


def test_the_share_is_a_percentage_of_the_delivery_s_rows() -> None:
    assert QuarantineShare(date(2026, 12, 9), passed=9_993, quarantined=7).pct == 0.07
    assert QuarantineShare(None, 0, 0).pct == 0.0


def test_describe_names_the_day_and_the_counts() -> None:
    share = QuarantineShare(date(2026, 12, 9), passed=190_000, quarantined=10_000)
    assert quarantine_gate.describe(share) == (
        "delivery day 2026-12-09: 10,000 of 200,000 readings quarantined (5.0%)"
    )
    assert "no readings" in quarantine_gate.describe(QuarantineShare(None, 0, 0))


def test_publish_sets_the_task_value_the_condition_reads() -> None:
    dbutils = MagicMock()
    quarantine_gate.publish(QuarantineShare(date(2026, 12, 9), 993, 7), dbutils)
    dbutils.jobs.taskValues.set.assert_called_once_with(key="quarantine_pct", value=0.7)


def test_publish_outside_a_job_only_prints(capsys) -> None:  # type: ignore[no-untyped-def]
    quarantine_gate.publish(QuarantineShare(None, 0, 0), None)
    assert "not set" in capsys.readouterr().out
