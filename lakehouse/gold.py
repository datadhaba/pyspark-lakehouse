"""Gold: the table the business reads. (Step 4 of the guide.)"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.spark import table


def build_daily_revenue(spark: SparkSession) -> int:
    """Rebuild gold_daily_revenue from silver: one row per recharge_date, circle, plan.

    Columns: recharge_date, circle, plan, recharges (count), revenue_inr (sum of amount)

    The catch: use the customer's circle and plan AS THEY WERE ON THE RECHARGE DATE,
    not as they are today. Join silver_recharges to dim_customer on customer_id AND
    valid_from <= recharge_date < valid_to (a point-in-time join).
    Overwrite the table each run and return its row count.
    """
    raise NotImplementedError("TODO: step 4")
