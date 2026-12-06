"""Silver: clean, deduplicated, history-aware tables. (Steps 2 and 3 of the guide.)"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.spark import table

OPEN_END = "9999-12-31"
TRACKED = ["circle", "plan", "status"]


def _exists(spark, name):
    return DeltaTable.isDeltaTable(spark, table(name))


def upsert_recharges(spark: SparkSession, day: str) -> int:
    """Clean bronze_recharges for `day` and MERGE it into silver_recharges. Return the number of NEW rows.

    Rules (see BRIEF.md):
      * amount -> int; drop rows with amount <= 0 or no recharge_id
      * recharged_at -> timestamp; recharge_date = the date in India time
        (hint: F.to_date(F.from_utc_timestamp(col, "Asia/Kolkata")))
      * the same recharge_id can arrive twice in a day AND again on a later day: keep ONE row
        (dedup the batch, then MERGE ... whenNotMatchedInsertAll)
    Columns: recharge_id, customer_id, amount, recharged_at, recharge_date, channel
    Create the table the first time (an empty write is fine).
    """
    raise NotImplementedError("TODO: step 2")


def scd2_customers(spark: SparkSession, day: str) -> int:
    """Keep dim_customer as a Type 2 slowly changing dimension. Return how many rows changed or were added.

    Columns: customer_id, name, circle, plan, status, valid_from, valid_to, is_current
      * clean the snapshot first: trim text, status in lower case
      * first run: every customer gets valid_from = day, valid_to = 9999-12-31, is_current = true
      * later days, for each customer whose circle, plan or status changed:
          close the current row  (valid_to = day, is_current = false)
          insert a new row       (valid_from = day, valid_to = 9999-12-31, is_current = true)
      * brand-new customers: insert one current row
      * nothing changed: do nothing (so re-running a day changes nothing)
    Hint: the "staged union" MERGE pattern. Look up "Delta Lake SCD type 2 merge".
    """
    raise NotImplementedError("TODO: step 3")
