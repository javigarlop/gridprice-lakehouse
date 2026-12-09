"""Waiting for the twin's Dagster runs in CI (ADR 0019), without Dagster."""

from __future__ import annotations

import io
import json
from typing import Any

import pytest

from gridprice import twin_runs
from gridprice.twin_runs import Check, Run


def _run(status: str, run_id: str = "aaaaaaaa-1", created: float = 10.0) -> Run:
    return Run(run_id, "pipeline_job", status, created, 20.0, 80.0 if status != "STARTED" else None)


class _Polls:
    """Answers each poll with the next list of runs, and stands in for the clock."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *answers: list[Run]) -> None:
        self.answers = list(answers)
        self.sleeps = 0
        self.now = 0.0
        monkeypatch.setattr(twin_runs.time, "sleep", self.sleep)
        monkeypatch.setattr(twin_runs.time, "monotonic", self.clock)

    def fetch(self, job: str, after: float) -> list[Run]:
        assert (job, after) == ("pipeline_job", 5.0)
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]

    def sleep(self, seconds: float) -> None:
        self.sleeps += 1
        self.now += seconds

    def clock(self) -> float:
        return self.now


def test_waits_until_a_run_exists_and_every_run_is_done(monkeypatch: pytest.MonkeyPatch) -> None:
    polls = _Polls(
        monkeypatch,
        [],
        [_run("QUEUED")],
        [_run("SUCCESS"), _run("STARTED", "b")],
        [_run("SUCCESS")],
    )

    found = twin_runs.wait("pipeline_job", 5.0, 600, fetch=polls.fetch)

    assert [run.status for run in found] == ["SUCCESS"]
    assert polls.sleeps == 3
    assert found[0].minutes == 1.0


def test_times_out_with_the_runs_it_saw(monkeypatch: pytest.MonkeyPatch) -> None:
    polls = _Polls(monkeypatch, [_run("STARTED", "12345678-x")])

    with pytest.raises(TimeoutError, match="not done after 1 min \\(12345678 STARTED\\)"):
        twin_runs.wait("pipeline_job", 5.0, 60, poll=15, fetch=polls.fetch)
    assert polls.sleeps == 4


def test_main_fails_when_a_run_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        twin_runs, "wait", lambda *_, **__: [_run("SUCCESS"), _run("FAILURE", "bbbbbbbb-2")]
    )
    monkeypatch.setattr(twin_runs, "checks", lambda _: [])

    assert twin_runs.main(["--job", "pipeline_job", "--after", "5"]) == 1


@pytest.mark.parametrize(
    ("check", "code"),
    [
        (Check("prices_availability", success=False, severity="WARN"), 0),
        (Check("readings_latency", success=False, severity="ERROR"), 1),
        (Check("readings_latency", success=True, severity="ERROR"), 0),
    ],
)
def test_main_fails_only_on_a_failed_error_check(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], check: Check, code: int
) -> None:
    monkeypatch.setattr(twin_runs, "wait", lambda *_, **__: [_run("SUCCESS")])
    monkeypatch.setattr(twin_runs, "checks", lambda _: [check])

    assert twin_runs.main(["--job", "slo_job", "--after", "5"]) == code
    assert f"check {check.name}: " in capsys.readouterr().out


class _Response(io.BytesIO):
    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_runs_reads_the_graphql_answer_oldest_first(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[dict[str, Any]] = []
    answer = {
        "data": {
            "runsOrError": {
                "__typename": "Runs",
                "results": [
                    {
                        "runId": "new",
                        "jobName": "pipeline_job",
                        "status": "SUCCESS",
                        "creationTime": 20.0,
                        "startTime": 21.0,
                        "endTime": 81.0,
                    },
                    {
                        "runId": "old",
                        "jobName": "pipeline_job",
                        "status": "FAILURE",
                        "creationTime": 10.0,
                        "startTime": None,
                        "endTime": None,
                    },
                ],
            }
        }
    }

    def urlopen(request: Any, timeout: float) -> _Response:
        assert timeout == 30
        sent.append(json.loads(request.data))
        return _Response(json.dumps(answer).encode())

    monkeypatch.setattr(twin_runs.urllib.request, "urlopen", urlopen)

    found = twin_runs.runs("pipeline_job", 5.0)

    assert [run.run_id for run in found] == ["old", "new"]
    assert found[0].minutes is None
    assert sent[0]["variables"] == {"filter": {"pipelineName": "pipeline_job", "createdAfter": 5.0}}


def test_runs_refuses_urls_that_are_not_http() -> None:
    with pytest.raises(ValueError, match="not an HTTP URL"):
        twin_runs.runs("pipeline_job", 0, url="file:///etc/passwd")


def test_ignore_checks_still_fails_on_a_failed_run(monkeypatch: pytest.MonkeyPatch) -> None:
    failed_check = [Check("readings_latency", success=False, severity="ERROR")]
    monkeypatch.setattr(twin_runs, "checks", lambda _: failed_check)
    args = ["--job", "slo_job", "--after", "5", "--ignore-checks"]

    monkeypatch.setattr(twin_runs, "wait", lambda *_, **__: [_run("SUCCESS")])
    assert twin_runs.main(args) == 0
    monkeypatch.setattr(twin_runs, "wait", lambda *_, **__: [_run("FAILURE")])
    assert twin_runs.main(args) == 1
