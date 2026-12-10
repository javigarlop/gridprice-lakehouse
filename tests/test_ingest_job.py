"""The ingest job's two pipeline updates and the Gold condition between them.

The job refreshes the one pipeline twice, with a table list each time (``refresh_selection``),
so a dataset added to ``src/gridprice/pipelines/`` but to neither list would silently stop
refreshing on Databricks. These tests read the dataset names from the pipeline sources.
"""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
PIPELINES = ROOT / "src" / "gridprice" / "pipelines"
JOB = ROOT / "resources" / "ingest.job.yml"

# name="…" in @dp.table / @dp.materialized_view, and the second argument of checked_dataset.
DECORATED = re.compile(r'@dp\.\w+\(\s*name="([^"]+)"')
CHECKED = re.compile(r'@checked_dataset\(\s*spark,\s*"([^"]+)"')


def datasets(layer: str) -> set[str]:
    names: set[str] = set()
    for source in (PIPELINES / layer).glob("*.py"):
        text = source.read_text()
        names |= set(DECORATED.findall(text)) | set(CHECKED.findall(text))
    return names


def tasks() -> dict[str, dict]:
    job = yaml.safe_load(JOB.read_text())["resources"]["jobs"]["ingest"]
    return {task["task_key"]: task for task in job["tasks"]}


def test_the_first_update_refreshes_every_bronze_and_silver_dataset() -> None:
    expected = datasets("bronze") | datasets("silver")
    assert len(expected) == 19  # 4 Bronze, 5 checked, 5 Silver, 5 quarantine
    assert set(tasks()["bronze_silver"]["pipeline_task"]["refresh_selection"]) == expected


def test_the_second_update_refreshes_gold_only() -> None:
    assert set(tasks()["gold"]["pipeline_task"]["refresh_selection"]) == datasets("gold")


def test_every_task_but_the_condition_retries() -> None:
    for key, task in tasks().items():
        if "condition_task" in task:
            assert "max_retries" not in task, key
            continue
        assert task.get("max_retries", 0) >= 1, key
        assert task.get("min_retry_interval_millis", 0) >= 60_000, key
        if "pipeline_task" in task:
            # Long enough for an erasure recompute holding the pipeline to finish.
            assert task["min_retry_interval_millis"] >= 600_000, key


def test_gold_runs_only_on_the_condition_s_true_branch() -> None:
    all_tasks = tasks()
    assert all_tasks["gold"]["depends_on"] == [{"task_key": "gold_allowed", "outcome": "true"}]
    condition = all_tasks["gold_allowed"]["condition_task"]
    assert condition["left"] == "{{tasks.quarantine_gate.values.quarantine_pct}}"
    assert condition["op"] == "LESS_THAN_OR_EQUAL"
    assert all_tasks["quarantine_gate"]["depends_on"] == [{"task_key": "bronze_silver"}]
