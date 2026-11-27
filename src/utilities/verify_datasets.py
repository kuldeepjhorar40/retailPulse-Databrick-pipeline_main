"""Independent check of generated datasets using pandas (no Spark needed).

Counts the data problems actually present in the files and compares row counts
with the >=1,000 requirement. Exit code 1 if a requirement fails.

Usage: python src/utilities/verify_datasets.py [datasets_dir]
"""
import re
import sys
from pathlib import Path

import pandas as pd

EMAIL_RE = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
ISO_DATE = r"^\d{4}-\d{2}-\d{2}$"
VALID_PAY = {"SUCCESS", "FAILED", "PENDING", "REFUNDED"}


def num(s):
    return pd.to_numeric(s, errors="coerce")


def main(root="datasets"):
    d = Path(root)
    rd = lambda n: pd.read_csv(d / n, dtype=str, keep_default_na=False, na_values=[""])
    cust, prod, orders = rd("customers.csv"), rd("products.csv"), rd("orders.csv")
    pay, dlv = rd("payments.csv"), rd("deliveries.csv")
    events = pd.read_json(d / "website_events.json", lines=True, dtype=False)

    rows = {"customers": len(cust), "products": len(prod), "orders": len(orders),
            "payments": len(pay), "deliveries": len(dlv), "website_events": len(events)}

    cust_ids = set(cust["customer_id"].dropna())
    order_ids = set(orders["order_id"].dropna())
    ship = pd.to_datetime(dlv["ship_date"], format="%Y-%m-%d", errors="coerce")
    deliv = pd.to_datetime(dlv["delivered_date"], format="%Y-%m-%d", errors="coerce")

    checks = {
        "customers: duplicate customer_id": int(cust["customer_id"].duplicated().sum()),
        "customers: invalid email": int((cust["email"].notna() & ~cust["email"].fillna("").str.match(EMAIL_RE)).sum()),
        "customers: null email": int(cust["email"].isna().sum()),
        "customers: non-ISO signup_date": int((~cust["signup_date"].fillna("").str.match(ISO_DATE)).sum()),
        "products: duplicate product_id": int(prod["product_id"].duplicated().sum()),
        "products: negative price": int((num(prod["price"]) < 0).sum()),
        "products: non-numeric price": int((num(prod["price"]).isna() & prod["price"].notna()).sum()),
        "orders: duplicate order_id": int(orders["order_id"].duplicated().sum()),
        "orders: negative total_amount": int((num(orders["total_amount"]) < 0).sum()),
        "orders: non-numeric total_amount": int((num(orders["total_amount"]).isna() & orders["total_amount"].notna()).sum()),
        "orders: null customer_id": int(orders["customer_id"].isna().sum()),
        "orders: orphan customer_id (FK)": int((orders["customer_id"].notna() & ~orders["customer_id"].isin(cust_ids)).sum()),
        "orders: non-ISO order_date": int((~orders["order_date"].fillna("").str.match(ISO_DATE)).sum()),
        "orders: future order_date (>2025-12-31)": int((orders["order_date"].fillna("") > "2025-12-31").sum()),
        "payments: duplicate payment_id": int(pay["payment_id"].duplicated().sum()),
        "payments: invalid payment_status": int((~pay["payment_status"].isin(VALID_PAY)).sum()),
        "payments: negative amount": int((num(pay["amount"]) < 0).sum()),
        "payments: orphan order_id (FK)": int((~pay["order_id"].isin(order_ids)).sum()),
        "payments: FAILED status rows": int((pay["payment_status"] == "FAILED").sum()),
        "deliveries: duplicate delivery_id": int(dlv["delivery_id"].duplicated().sum()),
        "deliveries: delivered before shipped": int((deliv < ship).sum()),
        "deliveries: null carrier": int(dlv["carrier"].isna().sum()),
        "events: duplicate event_id": int(events["event_id"].duplicated().sum()),
        "events: anonymous (null customer_id)": int(events["customer_id"].isna().sum()),
        "events: invalid event_ts": int(pd.to_datetime(events["event_ts"], format="%Y-%m-%dT%H:%M:%SZ", errors="coerce").isna().sum()),
    }

    print("ROW COUNTS (requirement: >= 1,000 each)")
    ok = True
    for k, v in rows.items():
        flag = "OK " if v >= 1000 else "FAIL"
        ok &= v >= 1000
        print(f"  [{flag}] {k:<16}{v:>8,}")
    print("\nPROBLEMS FOUND IN THE FILES")
    for k, v in checks.items():
        print(f"  {k:<44}{v:>6,}")
    # every injected problem family must actually exist
    must_exist = [k for k in checks if not k.startswith("events: anonymous") and "FAILED" not in k]
    missing = [k for k in must_exist if checks[k] == 0]
    if missing:
        ok = False
        print("\nFAIL - expected problems not present:", missing)
    print("\nRESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "datasets"))
