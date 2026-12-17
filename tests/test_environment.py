import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).parent.parent


def test_serverless_environment_matches_local_spark():
    """environment.yml and pyproject.toml must move together.

    Serverless environment 4 runs Databricks Connect 17, which is Spark 4.0.
    """
    env = (ROOT / "environment.yml").read_text()
    assert re.search(r'^environment_version: "4"$', env, re.MULTILINE)
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert "pyspark>=4.0,<4.1" in deps["dependencies"]


def test_every_notebook_names_the_environment():
    for notebook in sorted((ROOT / "notebooks").glob("*.py")):
        assert "environment.yml" in notebook.read_text(), notebook.name
