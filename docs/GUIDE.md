# Step-by-step guide

About 8 to 12 hours. Commit after every step.

## Step 0 · Set up (20 min)
1. **Use this template → Create a new repository** (public). Open it in **Codespaces** (Java is pre-installed there) or clone it and install Java 17 or 21.
2. `make setup` and `make data SEED=<your-github-username>`.
3. Compare `customers.csv` for two days: find a customer whose plan changed.

## Step 1 · Read bronze (30 min) · `lakehouse/bronze.py`
Notice `replaceWhere`: re-running a day replaces only that day's slice. Run one day and look at the table:
```python
from lakehouse.spark import get_spark, table
spark = get_spark(); spark.read.format("delta").load(table("bronze_customers")).show(5)
```

## Step 2 · Silver recharges with MERGE (1 to 2 h) · `silver.py`
Dedup the batch with `dropDuplicates(["recharge_id"])`, then `DeltaTable.forPath(...).merge(...).whenNotMatchedInsertAll()`.
**Interview angle:** "How do you handle duplicates and late data?" MERGE on a business key.

## Step 3 · SCD Type 2 (3 to 4 h) · `silver.py`
The classic interview question. Find the changed rows (`<=>` is null-safe equality), then build a staged frame: one copy of each changed row keyed by customer_id (to close the old version) and one copy with a null key (to insert the new version). One MERGE does both.

## Step 4 · Gold with a point-in-time join (1 h) · `gold.py`
Join on customer_id AND `valid_from <= recharge_date < valid_to`. The check verifies that revenue ÷ recharges equals the plan price in every row: that only holds if your join is correct.

## Step 5 · Time travel (15 min, for your README)
```python
spark.sql(f"DESCRIBE HISTORY delta.`{table('dim_customer')}`").show()
spark.read.format("delta").option("versionAsOf", 0).load(table("dim_customer")).count()
```

## Step 6 · Your README (1 h)
Replace every TODO. Push, watch **Actions → Data Dhaba check** go green, paste your repo link on datadhaba.in, pin the repo.

## Stuck?
Ask in the Data Dhaba WhatsApp group with the failing check. Pro members get the full solution walkthrough.
