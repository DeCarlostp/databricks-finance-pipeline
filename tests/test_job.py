"""The weekly job in databricks.yml runs the notebooks in the documented order.

The run order is written once per notebook header, as

    # MAGIC Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance.

and the README repeats it. The job must run the same notebooks in the same
order, each task waiting for the one before it.
"""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parent.parent
BUNDLE = ROOT / "databricks.yml"
ORDER_LINE = re.compile(r"Run order: ((?:\w+ -> )+\w+)\.")


def documented_order(path: Path) -> list[str]:
    """The notebook names in the 'Run order:' line of a file."""
    orders = {m.group(1) for m in ORDER_LINE.finditer(path.read_text())}
    assert len(orders) == 1, f"{path.name} should state one run order: {orders}"
    return orders.pop().split(" -> ")


@pytest.fixture(scope="module")
def bundle():
    return yaml.safe_load(BUNDLE.read_text())


@pytest.fixture(scope="module")
def job(bundle):
    jobs = bundle["resources"]["jobs"]
    assert list(jobs) == ["finpipe_weekly"]
    return jobs["finpipe_weekly"]


def run_order(tasks: list[dict]) -> list[dict]:
    """The tasks as a chain: the first has no dependency, each next one
    depends on exactly the task before it. Fails on anything else."""
    by_key = {t["task_key"]: t for t in tasks}
    assert len(by_key) == len(tasks), "task keys must be unique"
    first = [t for t in tasks if not t.get("depends_on")]
    assert len(first) == 1, "exactly one task should start the run"
    chain = first
    while len(chain) < len(tasks):
        after = [
            t
            for t in tasks
            if [d["task_key"] for d in t.get("depends_on", [])]
            == [chain[-1]["task_key"]]
        ]
        assert len(after) == 1, f"one task should follow {chain[-1]['task_key']}"
        chain.append(after[0])
    return chain


def notebook_name(task: dict) -> str:
    return Path(task["notebook_task"]["notebook_path"]).name


def test_notebook_headers_and_readme_agree_on_the_order():
    notebooks = sorted((ROOT / "notebooks").glob("*.py"))
    orders = [documented_order(n) for n in notebooks]
    orders.append(documented_order(ROOT / "README.md"))
    assert all(o == orders[0] for o in orders), orders
    assert orders[0] == [n.stem for n in notebooks]


def test_job_runs_the_notebooks_in_the_documented_order(job):
    chain = run_order(job["tasks"])
    expected = documented_order(ROOT / "notebooks" / "01_bronze.py")
    assert [notebook_name(t) for t in chain] == expected


def test_every_task_points_at_an_existing_notebook(job):
    for task in job["tasks"]:
        notebook = task["notebook_task"]
        # Git source: the path is relative to the repo root, without .py.
        assert notebook["source"] == "GIT", task["task_key"]
        assert not notebook["notebook_path"].endswith(".py"), task["task_key"]
        assert not notebook["notebook_path"].startswith(("/", "./")), task["task_key"]
        path = (ROOT / f"{notebook['notebook_path']}.py").resolve()
        assert path.is_file(), f"{task['task_key']}: {path} does not exist"
        assert path.parent == ROOT / "notebooks", task["task_key"]
        assert path.read_text().startswith("# Databricks notebook source\n")


def test_every_task_runs_on_serverless_with_one_retry(job):
    cluster_keys = {"existing_cluster_id", "new_cluster", "job_cluster_key"}
    assert "job_clusters" not in job
    for task in job["tasks"]:
        assert not cluster_keys & task.keys(), f"{task['task_key']} sets a cluster"
        # Notebooks take their environment from their own header.
        assert "environment_key" not in task, task["task_key"]
        assert task["max_retries"] == 1, task["task_key"]
        assert task["min_retry_interval_millis"] == 5 * 60 * 1000, task["task_key"]
        # Auto-optimization off: the one retry above is the only retry.
        assert task["disable_auto_optimization"] is True, task["task_key"]
        # As in the UI job: no task timeout, so the job timeout stops a hang.
        assert "timeout_seconds" not in task, task["task_key"]
    assert 0 < job["timeout_seconds"] <= 4 * 3600


def test_job_runs_main_from_github(job):
    git = job["git_source"]
    assert git["git_provider"] == "gitHub"
    assert git["git_branch"] == "main"
    assert git["git_url"] == "https://github.com/DeCarlostp/databricks-finance-pipeline"


def test_job_runs_weekly_on_sunday_at_four_pm_in_brisbane(job):
    schedule = job["schedule"]
    assert schedule["timezone_id"] == "Australia/Brisbane"
    assert schedule["pause_status"] == "UNPAUSED"
    seconds, minutes, hour, day, month, weekday = schedule[
        "quartz_cron_expression"
    ].split()
    assert (day, month, weekday) == ("?", "*", "SUN")
    assert hour == "16", "16:00, so a failure email arrives when it can be acted on"
    assert (seconds, minutes) == ("0", "0")


def test_run_duration_warning_at_ten_minutes_well_inside_the_timeout(job):
    assert job["health"]["rules"] == [
        {"metric": "RUN_DURATION_SECONDS", "op": "GREATER_THAN", "value": 600}
    ]
    # Normal runs take about 2 minutes; the warning comes long before the timeout.
    assert 600 < job["timeout_seconds"]
    assert job["email_notifications"]["on_duration_warning_threshold_exceeded"] == [
        "${workspace.current_user.userName}"
    ]


def test_one_run_at_a_time_and_failure_email_to_the_deployer(job):
    assert job["max_concurrent_runs"] == 1
    assert job["email_notifications"]["on_failure"] == [
        "${workspace.current_user.userName}"
    ]


def test_no_job_parameter_so_every_notebook_defaults_to_workspace(job):
    # As in the UI job: no parameter, so each notebook's widget default is used.
    assert "parameters" not in job
    for notebook in sorted((ROOT / "notebooks").glob("*.py")):
        widget = 'dbutils.widgets.text("catalog", "workspace")'
        assert widget in notebook.read_text(), notebook.name


def test_bundle_holds_no_host_token_or_email():
    text = BUNDLE.read_text()
    assert "host:" not in text
    assert not re.search(r"dapi[0-9a-f]{8,}", text), "looks like a token"
    assert not re.search(r"token\s*:", text, re.IGNORECASE)
    assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text), "an email address"
