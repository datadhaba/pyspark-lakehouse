"""Bronze: land each day's raw files as Delta tables, as they are. Done for you: read it first.

Bronze keeps everything (even bad rows) plus two audit columns, so you can always replay.
Re-running a day REPLACES that day's slice (replaceWhere), so it never duplicates.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.spark import ROOT, table

LANDING = ROOT / "data" / "landing"


def _write_day(df, name: str, day: str) -> int:
    df = df.withColumn("_ingest_day", F.lit(day)).withColumn("_source_file", F.input_file_name())
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"_ingest_day = '{day}'")
       .option("mergeSchema", "true")
       .save(table(name)))
    return df.count()


def ingest_customers(spark: SparkSession, day: str, landing=LANDING) -> int:
    df = spark.read.option("header", True).csv(str(landing / day / "customers.csv"))   # all strings on purpose
    return _write_day(df, "bronze_customers", day)


def ingest_recharges(spark: SparkSession, day: str, landing=LANDING) -> int:
    schema = "recharge_id string, customer_id string, amount string, recharged_at string, channel string"
    df = spark.read.schema(schema).json(str(landing / day / "recharges.jsonl"))
    return _write_day(df, "bronze_recharges", day)
