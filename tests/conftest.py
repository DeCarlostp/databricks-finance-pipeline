import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("finpipe-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def bronze_schema(spark):
    """An empty bronze schema, removed after the test."""
    spark.sql("CREATE DATABASE bronze_test")
    yield "bronze_test"
    spark.sql("DROP DATABASE bronze_test CASCADE")


@pytest.fixture
def silver_schema(spark):
    """An empty silver schema, removed after the test."""
    spark.sql("CREATE DATABASE silver_test")
    yield "silver_test"
    spark.sql("DROP DATABASE silver_test CASCADE")


@pytest.fixture
def gold_schema(spark):
    """An empty gold schema, removed after the test."""
    spark.sql("CREATE DATABASE gold_test")
    yield "gold_test"
    spark.sql("DROP DATABASE gold_test CASCADE")
