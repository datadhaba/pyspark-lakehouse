# Ticket DD-317: Revenue by plan that finance can trust

**From:** Head of Analytics, a mobile operator in India
**Priority:** High, quarterly results depend on it

> Our dashboard shows revenue by *today's* plan. When a customer moves from Prepaid 199 to Prepaid 499, all their old recharges suddenly count as 499 revenue. Finance is furious. Build a lakehouse that remembers history, so every rupee is counted under the plan and circle the customer had **on that day**.

## What arrives every day (`data/landing/<YYYY-MM-DD>/`)

| File | What it is |
|---|---|
| `customers.csv` | a **full snapshot** of every customer: customer_id, name, circle, plan, status, snapshot_date |
| `recharges.jsonl` | recharges sent that day: recharge_id, customer_id, amount, recharged_at, channel |

## What's wrong (the real job)

1. **History.** Every night about 60 customers change plan, move circle or churn, and new ones join. The snapshot only shows today.
2. **Messy text.** Circles with stray spaces, status sometimes `ACTIVE`.
3. **Duplicates.** A recharge can arrive twice in a file, and again in the next day's file.
4. **Late events.** Some recharges arrive only in the **next** day's file.
5. **Bad amounts.** A few recharges have amount 0 or negative.
6. **Time zones.** Times carry `+05:30`. Store instants in UTC, report dates in India time.

## Build (Delta Lake, medallion)

| Layer | Table | Rule |
|---|---|---|
| Bronze | `bronze_customers`, `bronze_recharges` | raw, plus `_ingest_day` (done for you) |
| Silver | `silver_recharges` | one row per recharge_id, MERGE, never append |
| Silver | `dim_customer` | **SCD Type 2**: valid_from, valid_to, is_current |
| Gold | `gold_daily_revenue` | per date, circle, plan, using the plan **as of the recharge date** |

**Done means:** the GitHub check is green, re-running a day changes nothing, and your README explains your design.
