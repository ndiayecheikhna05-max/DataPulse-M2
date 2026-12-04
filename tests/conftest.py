import pytest


@pytest.fixture(scope="session")
def spark():
    # Import différé : les tests qui n'utilisent pas Spark (ingestion, infra)
    # tournent même sur une machine sans pyspark ni Java.
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("datapulse-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
