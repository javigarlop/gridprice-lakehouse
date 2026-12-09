"""Wait for the twin's Dagster runs from outside the containers (the twin in CI, ADR 0019).

CI delivers files and lets the twin's own sensors start the runs, as they would on a laptop, then
waits here: until a job has at least one run created after a given time and all such runs have
finished. It fails if any of them didn't succeed or has a failed asset check of severity ERROR
(the SLO checks, dbt's tests), and prints each run's duration, steps and checks. A step's own
"timing:" log lines are printed too (the pipeline step logs each ``spark-pipelines`` run's time).

    python -m gridprice.twin_runs --job pipeline_job --after 1765280000 --timeout 3600

Standard library only, through the webserver's GraphQL API.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

URL = "http://localhost:3000/graphql"
QUERY = """
query Runs($filter: RunsFilter) {
  runsOrError(filter: $filter) {
    __typename
    ... on Runs { results { runId jobName status creationTime startTime endTime } }
    ... on PythonError { message }
  }
}
"""
CHECKS_QUERY = """
query Checks($runId: ID!) {
  logsForRun(runId: $runId) {
    __typename
    ... on EventConnection {
      events {
        __typename
        ... on AssetCheckEvaluationEvent { evaluation { checkName success severity } }
        ... on MessageEvent { message }
      }
    }
    ... on PythonError { message }
  }
}
"""
STEPS_QUERY = """
query Steps($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run { stepStats { stepKey status startTime endTime } }
    ... on PythonError { message }
  }
}
"""
TIMING = "timing: "
DONE = frozenset({"SUCCESS", "FAILURE", "CANCELED"})


@dataclass(frozen=True)
class Run:
    run_id: str
    job: str
    status: str
    created: float
    started: float | None
    ended: float | None

    @property
    def minutes(self) -> float | None:
        if self.started is None or self.ended is None:
            return None
        return round((self.ended - self.started) / 60, 1)


@dataclass(frozen=True)
class Check:
    name: str
    success: bool
    severity: str

    @property
    def fails_ci(self) -> bool:
        return not self.success and self.severity == "ERROR"


@dataclass(frozen=True)
class Step:
    key: str
    status: str | None
    started: float | None
    ended: float | None

    @property
    def minutes(self) -> float | None:
        if self.started is None or self.ended is None:
            return None
        return round((self.ended - self.started) / 60, 1)


def _graphql(query: str, variables: dict[str, Any], field: str, url: str) -> dict[str, Any]:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"not an HTTP URL: {url!r}")
    body = {"query": query, "variables": variables}
    request = urllib.request.Request(  # noqa: S310 - the scheme is checked above
        url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        answer: dict[str, Any] = json.load(response)
    result: dict[str, Any] = answer["data"][field]
    if result["__typename"] == "PythonError":
        raise RuntimeError(f"Dagster: {result['message']}")
    return result


def runs(job: str, after: float, url: str = URL) -> list[Run]:
    """Runs of ``job`` created after ``after`` (epoch seconds), oldest first."""
    variables = {"filter": {"pipelineName": job, "createdAfter": after}}
    result = _graphql(QUERY, variables, "runsOrError", url)
    found = [
        Run(r["runId"], r["jobName"], r["status"], r["creationTime"], r["startTime"], r["endTime"])
        for r in result["results"]
    ]
    return sorted(found, key=lambda run: run.created)


def _events(run_id: str, url: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = _graphql(CHECKS_QUERY, {"runId": run_id}, "logsForRun", url)[
        "events"
    ]
    return events


def checks(run_id: str, url: str = URL) -> list[Check]:
    """The asset check results a run logged."""
    return [
        Check(e["evaluation"]["checkName"], e["evaluation"]["success"], e["evaluation"]["severity"])
        for e in _events(run_id, url)
        if e["__typename"] == "AssetCheckEvaluationEvent"
    ]


def timings(run_id: str, url: str = URL) -> list[str]:
    """A run's "timing:" log lines, without the prefix."""
    return [
        e["message"].removeprefix(TIMING)
        for e in _events(run_id, url)
        if (e.get("message") or "").startswith(TIMING)
    ]


def steps(run_id: str, url: str = URL) -> list[Step]:
    """A run's steps, in the order they started."""
    result = _graphql(STEPS_QUERY, {"runId": run_id}, "runOrError", url)
    found = [
        Step(s["stepKey"], s["status"], s["startTime"], s["endTime"]) for s in result["stepStats"]
    ]
    return sorted(found, key=lambda step: step.started or 0.0)


def wait(
    job: str,
    after: float,
    timeout: float,
    *,
    poll: float = 15.0,
    fetch: Callable[[str, float], list[Run]] = runs,
) -> list[Run]:
    """Block until ``job`` has run since ``after`` and every such run is done; return them."""
    deadline = time.monotonic() + timeout
    while True:
        found = fetch(job, after)
        if found and all(run.status in DONE for run in found):
            return found
        if time.monotonic() >= deadline:
            states = ", ".join(f"{run.run_id[:8]} {run.status}" for run in found) or "no run"
            raise TimeoutError(f"{job}: not done after {timeout / 60:.0f} min ({states})")
        time.sleep(poll)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--job", required=True)
    parser.add_argument("--after", type=float, required=True, help="epoch seconds")
    parser.add_argument("--timeout", type=float, default=3600, help="seconds")
    parser.add_argument(
        "--ignore-checks",
        action="store_true",
        help="print failed checks but don't fail on them (a backfill, judged by a later run)",
    )
    args = parser.parse_args(argv)

    found = wait(args.job, args.after, args.timeout)
    failed = 0
    for run in found:
        print(f"{run.job} {run.run_id[:8]} {run.status} {run.minutes} min")
        for step in steps(run.run_id):
            print(f"  step {step.key}: {step.status} {step.minutes} min")
        for line in timings(run.run_id):
            print(f"  timing {line}")
        results = checks(run.run_id)
        for check in results:
            mark = "PASS" if check.success else f"FAIL ({check.severity})"
            print(f"  check {check.name}: {mark}")
        checks_fail = not args.ignore_checks and any(check.fails_ci for check in results)
        if run.status != "SUCCESS" or checks_fail:
            failed += 1
    if failed:
        print(f"{args.job}: {failed} of {len(found)} run(s) failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
