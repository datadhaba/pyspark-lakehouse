"""One place to build the Spark session. Done for you."""
import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]


def lake_path() -> Path:
    """Where the Delta tables live. Set DD_LAKE to put them somewhere else (the checks do)."""
    return Path(os.environ.get("DD_LAKE", ROOT / "data" / "lake"))


def table(name: str) -> str:
    return str(lake_path() / name)


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("data-dhaba-lakehouse")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")          # store instants in UTC; convert to IST on purpose
        .config("spark.sql.shuffle.partitions", "4")          # small data: don't make 200 tiny tasks
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
