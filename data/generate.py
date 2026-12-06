"""Make 5 days of files from a telecom operator's systems.

    python data/generate.py --seed <your-github-username>

Writes data/landing/<YYYY-MM-DD>/customers.csv  (full daily snapshot of every customer)
   and data/landing/<YYYY-MM-DD>/recharges.jsonl (recharges sent that day)
"""
import argparse, csv, hashlib, json, random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

LANDING = Path(__file__).parent / "landing"
IST = timezone(timedelta(hours=5, minutes=30))
CIRCLES = ["Karnataka", "Maharashtra", "Delhi NCR", "Tamil Nadu", "Telangana", "West Bengal"]
PLANS = {"Prepaid 199": 199, "Prepaid 299": 299, "Prepaid 499": 499, "Postpaid 599": 599}
CHANNELS = ["app", "upi", "retailer", "web"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", default="datadhaba")
    ap.add_argument("--days", type=int, default=5)
    a = ap.parse_args()
    rnd = random.Random(int(hashlib.sha256(a.seed.lower().encode()).hexdigest()[:12], 16))
    LANDING.mkdir(parents=True, exist_ok=True)

    cust = {}
    for i in range(1, 801):
        cust[f"C{i:05d}"] = {"name": f"Subscriber {i}", "circle": rnd.choice(CIRCLES), "plan": rnd.choice(list(PLANS)), "status": "active"}
    start = date(2025, 6, 1)
    rid = 7000000
    carry = []
    next_id = 801
    for d in range(a.days):
        day = start + timedelta(days=d)
        if d > 0:  # the world changes overnight
            for cid, c in rnd.sample(sorted(cust.items()), 60):
                k = rnd.random()
                if c["status"] == "churned":
                    continue
                if k < 0.6:
                    c["plan"] = rnd.choice([p for p in PLANS if p != c["plan"]])
                elif k < 0.85:
                    c["circle"] = rnd.choice([x for x in CIRCLES if x != c["circle"]])
                else:
                    c["status"] = "churned"
            for _ in range(25):
                cust[f"C{next_id:05d}"] = {"name": f"Subscriber {next_id}", "circle": rnd.choice(CIRCLES), "plan": rnd.choice(list(PLANS)), "status": "active"}
                next_id += 1
        folder = LANDING / day.isoformat()
        folder.mkdir(exist_ok=True)
        rows = [[cid, c["name"], f" {c['circle']}" if rnd.random() < 0.03 else c["circle"], c["plan"], c["status"].upper() if rnd.random() < 0.05 else c["status"], day.isoformat()]
                for cid, c in sorted(cust.items())]
        rnd.shuffle(rows)
        with open(folder / "customers.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["customer_id", "name", "circle", "plan", "status", "snapshot_date"])
            w.writerows(rows)

        lines = [json.dumps(r) for r in carry]
        carry = []
        active = [cid for cid, c in cust.items() if c["status"] == "active"]
        for _ in range(1500):
            rid += 1
            cid = rnd.choice(active)
            t = datetime(day.year, day.month, day.day, tzinfo=IST) + timedelta(seconds=rnd.randint(0, 86399))
            rec = {"recharge_id": f"R{rid}", "customer_id": cid, "amount": PLANS[cust[cid]["plan"]],
                   "recharged_at": t.isoformat(), "channel": rnd.choice(CHANNELS)}
            if rnd.random() < 0.01:
                rec["amount"] = rnd.choice([0, -199])
            if rnd.random() < 0.03:
                lines.append(json.dumps(rec))           # sent twice the same day
            if rnd.random() < 0.04:
                carry.append(rec)                        # sent again tomorrow (late duplicate)
                if rnd.random() < 0.5:
                    continue                             # ...or ONLY tomorrow: a late-arriving event
            lines.append(json.dumps(rec))
        (folder / "recharges.jsonl").write_text("\n".join(lines) + "\n")
    print(f"seed={a.seed}: {a.days} days in {LANDING}")


if __name__ == "__main__":
    main()
