"""Run the lakehouse for one day or all days, in order. Done for you.

    python -m lakehouse.pipeline --all
    python -m lakehouse.pipeline --day 2025-06-03
"""
import argparse

from lakehouse.bronze import LANDING, ingest_customers, ingest_recharges
from lakehouse.gold import build_daily_revenue
from lakehouse.silver import scd2_customers, upsert_recharges
from lakehouse.spark import get_spark


def run(spark, day: str, landing=LANDING) -> dict:
    out = {"day": day}
    out["bronze_customers"] = ingest_customers(spark, day, landing)
    out["bronze_recharges"] = ingest_recharges(spark, day, landing)
    out["dim_customer_changes"] = scd2_customers(spark, day)
    out["silver_new_recharges"] = upsert_recharges(spark, day)
    out["gold_rows"] = build_daily_revenue(spark)
    return out


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--day")
    g.add_argument("--all", action="store_true")
    a = ap.parse_args()
    spark = get_spark()
    days = sorted(p.name for p in LANDING.iterdir() if p.is_dir()) if a.all else [a.day]
    for d in days:
        print(run(spark, d))


if __name__ == "__main__":
    main()
