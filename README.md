# Telecom lakehouse with SCD Type 2

> TODO: one line on what this project does, in your words.

![Data Dhaba check](../../actions/workflows/check.yml/badge.svg)

## The problem

TODO: two or three sentences from [BRIEF.md](BRIEF.md). Why was revenue by plan wrong?

## Architecture

```
landing/<day>/customers.csv ──► bronze_customers ──► dim_customer (SCD2: valid_from / valid_to / is_current) ─┐
landing/<day>/recharges.jsonl ─► bronze_recharges ─► silver_recharges (MERGE on recharge_id) ─────────────────┴─► gold_daily_revenue
                                                                                          (point-in-time join)
```

## Decisions I made

TODO: at least three, with the reason. For example:
- Why SCD Type 2 and not just overwrite the customer table?
- Why MERGE instead of append for recharges?
- How does the point-in-time join work, and what breaks without it?

## What I'd do next

TODO: one or two things (OPTIMIZE and Z-ORDER, change data feed, schema enforcement, Databricks Workflows...).

## Run it

```bash
pip install -r requirements.txt          # needs Java 17 or 21
python data/generate.py --seed <your-github-username>
python -m lakehouse.pipeline --all
pytest -q checks
```

Or open in **GitHub Codespaces** (Java included) and run `make all`.

---
Built with [Data Dhaba](https://datadhaba.in): practise data engineering the way companies test it.
