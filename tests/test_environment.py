"""The serverless environment pinned in each notebook matches local Spark.

Each notebook's header is the one place its environment is set, in the format
Databricks writes:

    # /// script
    # [tool.databricks.environment]
    # environment_version = "4"
    # ///
"""

import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
NOTEBOOKS = sorted((ROOT / "notebooks").glob("*.py"))

# Serverless environment version -> the Spark line its Databricks Connect runs.
# Version 4 is Databricks Connect 17, which is Spark 4.0.
SPARK_FOR_ENVIRONMENT = {"4": "4.0"}

_HEADER = re.compile(r"^# /// script\n((?:#.*\n)*?)# ///$", re.MULTILINE)


def environment_version(notebook: Path) -> str:
    """The environment_version in a notebook's header block."""
    lines = notebook.read_text().splitlines(keepends=True)
    assert lines[0] == "# Databricks notebook source\n", notebook.name
    match = _HEADER.match("".join(lines[1:]))
    assert match, f"{notebook.name} has no '# /// script' header after line 1"
    body = "".join(
        line.removeprefix("#").removeprefix(" ")
        for line in match.group(1).splitlines(keepends=True)
    )
    return tomllib.loads(body)["tool"]["databricks"]["environment"][
        "environment_version"
    ]


def pinned_spark_line() -> str:
    """ "4.0" from the pin "pyspark>=4.0,<4.1" in pyproject.toml."""
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    pins = [d for d in deps["dependencies"] if d.startswith("pyspark")]
    assert len(pins) == 1, pins
    match = re.fullmatch(r"pyspark>=(\d+\.\d+)(?:\.0)?,<\d+\.\d+", pins[0])
    assert match, f"pyspark should be pinned to one minor line, got {pins[0]}"
    return match.group(1)


def test_there_are_notebooks():
    assert [n.stem for n in NOTEBOOKS] == [
        "01_bronze",
        "02_silver",
        "03_gold",
        "04_governance",
    ]


@pytest.mark.parametrize("notebook", NOTEBOOKS, ids=lambda n: n.stem)
def test_notebook_environment_matches_the_pyspark_pin(notebook):
    version = environment_version(notebook)
    assert version in SPARK_FOR_ENVIRONMENT, (
        f"{notebook.name}: environment {version} is not in SPARK_FOR_ENVIRONMENT"
    )
    assert SPARK_FOR_ENVIRONMENT[version] == pinned_spark_line(), notebook.name


def test_no_separate_environment_file():
    """The notebook headers are the single source of truth."""
    assert not (ROOT / "environment.yml").exists()
