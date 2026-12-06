"""The checks GitHub runs on every push. All green = your build is verified.

They run your pipeline for every day into a fresh lake, then compare it with answers
worked out independently from the raw files with pandas.
Run locally:  pytest -q checks      (takes a minute or two: Spark is starting up)
"""
import json
import os
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"
PRICE = {"Prepaid 199": 199, "Prepaid 299": 299, "Prepaid 499": 499, "Postpaid 599": 599}


@pytest.fixture(scope="session")
def lake(tmp_path_factory):
    if not LANDING.exists():
        pytest.fail("No data. Run: python data/generate.py --seed <your-github-username>")
    path = tmp_path_factory.mktemp("lake")
    os.environ["DD_LAKE"] = str(path)
    from lakehouse.pipeline import run
    from lakehouse.spark import get_spark
    spark = get_spark()
    days = sorted(p.name for p in LANDING.iterdir() if p.is_dir())
    for d in days:
        run(spark, d, LANDING)
    return spark, path, days


def read(spark, path, name):
    return spark.read.format("delta").load(str(path / name)).toPandas()


# ── the answers, from the raw files ──────────────────────────────────────
def ref_versions():
    snaps = []
    for day in sorted(p.name for p in LANDING.iterdir() if p.is_dir()):
        s = pd.read_csv(LANDING / day / "customers.csv", dtype=str)
        s["circle"] = s["circle"].str.strip()
        s["status"] = s["status"].str.strip().str.lower()
        s["day"] = day
        snaps.append(s)
    allsnaps = pd.concat(snaps).sort_values(["customer_id", "day"])
    key = allsnaps[["circle", "plan", "status"]].astype(str).agg("|".join, axis=1)
    allsnaps["changed"] = key.ne(key.groupby(allsnaps["customer_id"]).shift())
    v = allsnaps[allsnaps["changed"]].copy()
    v["valid_from"] = v["day"]
    v["valid_to"] = v.groupby("customer_id")["valid_from"].shift(-1).fillna("9999-12-31")
    return v[["customer_id", "circle", "plan", "status", "valid_from", "valid_to"]].reset_index(drop=True)


def ref_recharges():
    seen = {}
    for day in sorted(p.name for p in LANDING.iterdir() if p.is_dir()):
        for line in (LANDING / day / "recharges.jsonl").read_text().splitlines():
            r = json.loads(line)
            if int(r["amount"]) > 0 and r["recharge_id"] not in seen:
                seen[r["recharge_id"]] = r
    df = pd.DataFrame(seen.values())
    df["recharge_date"] = pd.to_datetime(df["recharged_at"], utc=True).dt.tz_convert("Asia/Kolkata").dt.date.astype(str)
    return df


# ── checks ───────────────────────────────────────────────────────────────
def test_tables_are_delta(lake):
    _, path, _ = lake
    for t in ["bronze_customers", "bronze_recharges", "silver_recharges", "dim_customer", "gold_daily_revenue"]:
        assert (path / t / "_delta_log").exists(), f"{t} is not a Delta table"


def test_silver_recharges_deduplicated(lake):
    spark, path, _ = lake
    got = read(spark, path, "silver_recharges")
    exp = ref_recharges()
    assert got["recharge_id"].is_unique, "silver_recharges has duplicate recharge_id: MERGE, don't append"
    assert (got["amount"] > 0).all(), "silver_recharges still has amount <= 0"
    assert set(got["recharge_id"]) == set(exp["recharge_id"]), \
        f"silver_recharges should have {len(exp)} recharges, it has {len(got)} (late ones must be kept, duplicates dropped)"


def test_recharge_date_is_india_time(lake):
    spark, path, _ = lake
    got = read(spark, path, "silver_recharges").set_index("recharge_id")
    exp = ref_recharges().set_index("recharge_id").reindex(got.index)
    wrong = (got["recharge_date"].astype(str) != exp["recharge_date"]).sum()
    assert wrong == 0, f"{wrong} recharges have the wrong recharge_date (convert to Asia/Kolkata first)"


def test_one_current_row_per_customer(lake):
    spark, path, _ = lake
    dim = read(spark, path, "dim_customer")
    cur = dim[dim["is_current"]]
    assert cur["customer_id"].is_unique, "some customers have more than one current row"
    assert set(cur["customer_id"]) == set(dim["customer_id"]), "some customers have no current row"


def test_scd2_history_is_exact(lake):
    spark, path, _ = lake
    dim = read(spark, path, "dim_customer")
    dim["valid_from"] = dim["valid_from"].astype(str)
    dim["valid_to"] = dim["valid_to"].astype(str)
    exp = ref_versions()
    cols = ["customer_id", "circle", "plan", "status", "valid_from", "valid_to"]
    g = dim[cols].sort_values(cols).reset_index(drop=True)
    e = exp[cols].sort_values(cols).reset_index(drop=True)
    assert len(g) == len(e), f"dim_customer should have {len(e)} versions, it has {len(g)}"
    pd.testing.assert_frame_equal(g, e, check_dtype=False)


def test_gold_uses_point_in_time_plan(lake):
    spark, path, _ = lake
    gold = read(spark, path, "gold_daily_revenue")
    assert len(gold) > 0, "gold_daily_revenue is empty"
    known = gold[gold["plan"].isin(PRICE)]
    per_recharge = known["revenue_inr"] / known["recharges"]
    bad = (per_recharge != known["plan"].map(PRICE)).sum()
    assert bad == 0, f"{bad} gold rows mix plans: join dim_customer as of the recharge date, not the current row"


def test_gold_totals(lake):
    spark, path, _ = lake
    gold = read(spark, path, "gold_daily_revenue")
    rech = ref_recharges()
    v = ref_versions()
    m = rech.merge(v, on="customer_id")
    m = m[(m["valid_from"] <= m["recharge_date"]) & (m["recharge_date"] < m["valid_to"])]
    exp = m.groupby(["recharge_date", "circle", "plan"]).agg(recharges=("recharge_id", "size"), revenue_inr=("amount", "sum")).reset_index()
    gold["recharge_date"] = gold["recharge_date"].astype(str)
    j = exp.merge(gold, on=["recharge_date", "circle", "plan"], how="outer", indicator=True)
    assert (j["_merge"] == "both").all(), "gold_daily_revenue has missing or extra (date, circle, plan) rows"
    assert (j["recharges_x"] == j["recharges_y"]).all() and (j["revenue_inr_x"] == j["revenue_inr_y"]).all(), "gold numbers are wrong"


def test_rerun_changes_nothing(lake):
    spark, path, days = lake
    from lakehouse.pipeline import run
    before = {t: read(spark, path, t).shape[0] for t in ["bronze_customers", "bronze_recharges", "silver_recharges", "dim_customer", "gold_daily_revenue"]}
    run(spark, days[-1], LANDING)
    after = {t: read(spark, path, t).shape[0] for t in before}
    assert before == after, f"re-running {days[-1]} changed row counts: {before} -> {after}"


def test_readme_is_yours():
    assert "TODO" not in (ROOT / "README.md").read_text(encoding="utf-8"), "README.md still has TODO markers (step 6)"
