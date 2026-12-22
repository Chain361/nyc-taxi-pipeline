import os

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark with Delta, or the Databricks session when run_on_databricks.py started the tests."""
    import lake

    if "TEST_SCHEMA" not in os.environ:
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession

        configure_spark_with_delta_pip(
            SparkSession.builder.master("local[2]").appName("tests")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")).getOrCreate()
    return lake.get_spark()
