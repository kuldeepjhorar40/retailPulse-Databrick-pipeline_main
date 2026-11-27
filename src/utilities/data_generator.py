"""RetailPulse synthetic data generator.

Generates six realistic e-commerce datasets (customers, products, orders,
payments, deliveries, website events) with deliberately injected data
problems, plus an incremental batch (new records, late-arriving records and
CDC change events) used in later phases.

Usage:
    python src/utilities/data_generator.py --output datasets --seed 42

Uses only the Python standard library, so it runs anywhere (laptop,
Databricks notebook, CI). Output is deterministic for a given seed.
A ground-truth log of every injected problem is written to
`<output>/_generation_report.json` so the data-quality framework (Phase 7)
can be checked against known answers.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from collections import Counter
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

# --------------------------------------------------------------------------
# Reference data
# --------------------------------------------------------------------------
FIRST = ["Aarav", "Vivaan", "Aditya", "Arjun", "Rohan", "Karan", "Rahul", "Amit", "Neha", "Priya",
         "Anjali", "Pooja", "Sneha", "Kavya", "Isha", "Riya", "Simran", "Manish", "Sahil", "Divya",
         "Harpreet", "Gurpreet", "Jaspreet", "Mehak", "Tanvi", "Nikhil", "Varun", "Deepak", "Meera", "Ritu"]
LAST = ["Sharma", "Verma", "Singh", "Kaur", "Gupta", "Mehta", "Patel", "Reddy", "Iyer", "Nair",
        "Chopra", "Malhotra", "Bansal", "Sandhu", "Gill", "Joshi", "Kapoor", "Khanna", "Sethi", "Bhatia"]
DOMAINS = ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com", "rediffmail.com"]
CITIES = [("Ludhiana", "Punjab"), ("Chandigarh", "Chandigarh"), ("Amritsar", "Punjab"), ("Delhi", "Delhi"),
          ("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"), ("Bengaluru", "Karnataka"),
          ("Hyderabad", "Telangana"), ("Chennai", "Tamil Nadu"), ("Kolkata", "West Bengal"),
          ("Jaipur", "Rajasthan"), ("Lucknow", "Uttar Pradesh"), ("Ahmedabad", "Gujarat"),
          ("Gurugram", "Haryana"), ("Noida", "Uttar Pradesh")]
SEGMENTS = ["Regular", "Premium", "New"]

CATEGORIES = {  # category -> (min price, max price, product nouns)
    "Electronics": (500, 60000, ["Headphones", "Smartwatch", "Speaker", "Power Bank", "Keyboard", "Webcam"]),
    "Fashion": (299, 5000, ["T-Shirt", "Jeans", "Jacket", "Sneakers", "Kurta", "Backpack"]),
    "Home & Kitchen": (199, 15000, ["Mixer", "Cookware Set", "Lamp", "Bedsheet", "Water Bottle", "Air Fryer"]),
    "Beauty": (99, 3000, ["Face Wash", "Moisturizer", "Perfume", "Hair Dryer", "Lipstick", "Serum"]),
    "Books": (99, 999, ["Novel", "Cookbook", "Biography", "Workbook", "Comic", "Guide"]),
    "Sports": (299, 12000, ["Yoga Mat", "Dumbbell Set", "Cricket Bat", "Football", "Racket", "Gym Gloves"]),
    "Grocery": (29, 800, ["Almonds", "Green Tea", "Olive Oil", "Oats", "Peanut Butter", "Honey"]),
    "Toys": (149, 3500, ["Puzzle", "Building Blocks", "RC Car", "Board Game", "Doll House", "Art Kit"]),
}
BRANDS = ["Zenix", "Urbanly", "Nova", "Kiwa", "Brio", "Aster", "Lumo", "Pyrex", "Vento", "Orbit"]
VARIANTS = ["Pro", "Lite", "Plus", "Max", "Mini", "Classic"]

ORDER_STATUSES = ["Placed", "Shipped", "Delivered", "Cancelled", "Returned"]
CHANNELS = ["Web", "Mobile App"]
PAY_METHODS = ["UPI", "Credit Card", "Debit Card", "Net Banking", "COD", "Wallet"]
PAY_METHOD_W = [40, 20, 15, 8, 12, 5]
CARRIERS = ["Delhivery", "BlueDart", "Ecom Express", "India Post", "XpressBees"]
EVENT_TYPES = ["page_view", "search", "product_view", "add_to_cart", "remove_from_cart", "checkout_start", "purchase"]
EVENT_W = [30, 12, 28, 12, 4, 8, 6]
DEVICES = [("mobile", "Android"), ("mobile", "iOS"), ("desktop", "Windows"), ("desktop", "macOS"), ("tablet", "Android")]

BASE_START, BASE_END = date(2024, 1, 1), date(2025, 6, 30)
INCR_START, INCR_END = date(2025, 7, 1), date(2025, 7, 31)
LATE_START, LATE_END = date(2025, 3, 1), date(2025, 6, 30)


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def rand_date(rng: random.Random, a: date, b: date) -> date:
    return a + timedelta(days=rng.randint(0, max((b - a).days, 0)))


def fmt_date(rng, d, issues, key, p_bad=0.03):
    """ISO date normally; occasionally dd/mm/YYYY (inconsistent format)."""
    if d is None:
        return None
    if rng.random() < p_bad:
        issues[f"{key}.mixed_date_format"] += 1
        return d.strftime("%d/%m/%Y")
    return d.isoformat()


def add_duplicates(rng, rows, rate, key, issues, mutate=None):
    """Append copies of random rows (optionally mutated) and shuffle."""
    k = int(len(rows) * rate)
    dups = []
    for r in rng.sample(rows, k):
        c = dict(r)
        if mutate:
            mutate(c)
        dups.append(c)
    issues[f"{key}.duplicate_rows"] += k
    out = rows + dups
    rng.shuffle(out)
    return out


def write_csv(path: Path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)  # None -> empty field (becomes null in Spark)


def write_jsonl(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


# --------------------------------------------------------------------------
# Clean entity builders
# --------------------------------------------------------------------------
def make_customers(rng, n, id_start, sign_lo, sign_hi):
    rows = []
    for i in range(id_start + 1, id_start + n + 1):
        fn, ln = rng.choice(FIRST), rng.choice(LAST)
        city, state = rng.choice(CITIES)
        rows.append(dict(
            customer_id=f"C{i:05d}", first_name=fn, last_name=ln,
            email=f"{fn}.{ln}{i}@{rng.choice(DOMAINS)}".lower(),
            phone=f"+91{rng.randint(6000000000, 9999999999)}",
            city=city, state=state, signup_date=rand_date(rng, sign_lo, sign_hi),
            segment=rng.choices(SEGMENTS, weights=[60, 25, 15])[0]))
    return rows


def make_products(rng, n):
    rows = []
    for i in range(1, n + 1):
        cat = rng.choice(list(CATEGORIES))
        lo, hi, nouns = CATEGORIES[cat]
        price = round(lo + (hi - lo) * rng.random() ** 3, 2)  # skewed: many cheap, few expensive
        rows.append(dict(
            product_id=f"P{i:05d}",
            product_name=f"{rng.choice(BRANDS)} {rng.choice(nouns)} {rng.choice(VARIANTS)}",
            category=cat, brand=rng.choice(BRANDS), price=price,
            cost=round(price * rng.uniform(0.55, 0.85), 2),
            stock_qty=rng.randint(0, 500),
            created_date=rand_date(rng, date(2022, 1, 1), date(2023, 12, 31))))
    return rows


def make_orders(rng, customers, cust_w, products, n, start, end, id_start):
    prod_w = [rng.paretovariate(1.2) for _ in products]  # a few bestsellers
    rows = []
    for k in range(id_start + 1, id_start + n + 1):
        c = rng.choices(customers, weights=cust_w)[0]
        p = rng.choices(products, weights=prod_w)[0]
        od = rand_date(rng, max(start, c["signup_date"]), end)
        qty = rng.choices([1, 2, 3, 4, 5], weights=[55, 25, 10, 6, 4])[0]
        disc = rng.choice([0, 0, 0, 5, 10, 15, 20])
        status = rng.choices(ORDER_STATUSES, weights=[4, 6, 72, 11, 7])[0]
        if (end - od).days > 10 and status in ("Placed", "Shipped"):
            status = "Delivered"  # old orders are not still "in progress"
        rows.append(dict(
            order_id=f"O{k:06d}", customer_id=c["customer_id"], product_id=p["product_id"],
            order_date=od, quantity=qty, unit_price=p["price"], discount_pct=disc,
            total_amount=round(qty * p["price"] * (1 - disc / 100), 2),
            order_status=status, channel=rng.choices(CHANNELS, weights=[45, 55])[0]))
    return rows


def make_payments(rng, orders, id_start):
    rows, n = [], id_start

    def add(o, status, method, minute_offset=0):
        nonlocal n
        n += 1
        ts = datetime.combine(o["order_date"], dtime(rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59)))
        rows.append(dict(payment_id=f"PAY{n:07d}", order_id=o["order_id"], payment_method=method,
                         payment_status=status, amount=o["total_amount"], currency="INR",
                         payment_ts=ts + timedelta(minutes=minute_offset)))

    for o in orders:
        method = rng.choices(PAY_METHODS, weights=PAY_METHOD_W)[0]
        s = o["order_status"]
        if s == "Cancelled":
            add(o, rng.choices(["FAILED", "REFUNDED"], weights=[60, 40])[0], method)
        elif s == "Returned":
            add(o, "REFUNDED", method)
        else:
            r = rng.random()
            if r < 0.88:
                add(o, "SUCCESS", method)
            elif r < 0.96:  # failed first attempt, customer retries
                add(o, "FAILED", method)
                add(o, "SUCCESS", rng.choice(PAY_METHODS), minute_offset=rng.randint(2, 30))
            else:
                add(o, "PENDING", method)
    return rows


def make_deliveries(rng, orders, id_start):
    rows, n = [], id_start
    for o in orders:
        if o["order_status"] not in ("Shipped", "Delivered", "Returned"):
            continue
        n += 1
        ship = o["order_date"] + timedelta(days=rng.randint(1, 3))
        expected = ship + timedelta(days=rng.randint(2, 7))
        if o["order_status"] == "Shipped":
            delivered, dstatus = None, "In Transit"
        else:
            delivered = max(ship + timedelta(days=1), expected + timedelta(days=round(rng.gauss(0.4, 1.8))))
            dstatus = "Returned" if o["order_status"] == "Returned" else "Delivered"
        rows.append(dict(delivery_id=f"D{n:06d}", order_id=o["order_id"], carrier=rng.choice(CARRIERS),
                         ship_date=ship, expected_delivery_date=expected, delivered_date=delivered,
                         delivery_status=dstatus, delivery_fee=rng.choice([0, 0, 40, 60, 99])))
    return rows


def make_events(rng, n, start, end, customers, cust_w, products, id_start):
    rows = []
    span = (end - start).days + 1
    for k in range(id_start + 1, id_start + n + 1):
        etype = rng.choices(EVENT_TYPES, weights=EVENT_W)[0]
        anonymous = rng.random() < 0.30  # realistic: not-logged-in visitors
        cust = None if anonymous else rng.choices(customers, weights=cust_w)[0]["customer_id"]
        dev, os_ = rng.choice(DEVICES)
        ts = datetime.combine(start + timedelta(days=rng.randrange(span)),
                              dtime(rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59)))
        rows.append(dict(
            event_id=f"E{k:07d}", session_id=f"S{rng.randint(1, 10**6):07d}", customer_id=cust,
            event_type=etype,
            product_id=rng.choice(products)["product_id"] if etype not in ("page_view", "search") else None,
            event_ts=ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            page_url="/search?q=" + rng.choice(["shoes", "phone", "yoga", "tea", "lamp"]) if etype == "search"
            else rng.choice(["/home", "/category", "/product", "/cart", "/checkout"]),
            device={"type": dev, "os": os_}))
    return rows


# --------------------------------------------------------------------------
# Data-problem injection (returns CSV-ready dicts with strings)
# --------------------------------------------------------------------------
def dirty_customers(rng, rows, issues):
    bad_email = [lambda e: e.replace("@", ""), lambda e: e.replace("@", "@@"),
                 lambda e: e.split("@")[0] + "@", lambda e: e.replace(".com", ""), lambda e: e.replace("@", " @ ")]
    out = []
    for r in rows:
        r = dict(r)
        r["signup_date"] = fmt_date(rng, r["signup_date"], issues, "customers")
        x = rng.random()
        if x < 0.04:
            r["email"] = rng.choice(bad_email)(r["email"]); issues["customers.invalid_email"] += 1
        elif x < 0.055:
            r["email"] = None; issues["customers.null_email"] += 1
        if rng.random() < 0.05:
            r["phone"] = None; issues["customers.null_phone"] += 1
        if rng.random() < 0.03:
            r["city"] = None; issues["customers.null_city"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.03, "customers", issues,
                          mutate=lambda c: c.update(email=(c["email"] or "").upper() or None))


def dirty_products(rng, rows, issues):
    out = []
    for r in rows:
        r = dict(r)
        r["created_date"] = fmt_date(rng, r["created_date"], issues, "products")
        x = rng.random()
        if x < 0.01:
            r["price"] = -abs(r["price"]); issues["products.negative_price"] += 1
        elif x < 0.015:
            r["price"] = rng.choice(["N/A", "free", "abc"]); issues["products.non_numeric_price"] += 1
        if rng.random() < 0.02:
            r["category"] = None; issues["products.null_category"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.02, "products", issues)


def dirty_orders(rng, rows, issues):
    out = []
    for r in rows:
        r = dict(r)
        od = r["order_date"]
        if rng.random() < 0.008:
            od = od + timedelta(days=rng.randint(300, 500)); issues["orders.future_order_date"] += 1
        r["order_date"] = fmt_date(rng, od, issues, "orders")
        x = rng.random()
        if x < 0.008:
            r["total_amount"] = -abs(r["total_amount"]); issues["orders.negative_amount"] += 1
        elif x < 0.011:
            r["total_amount"] = rng.choice(["N/A", "abc", "--"]); issues["orders.non_numeric_amount"] += 1
        y = rng.random()
        if y < 0.005:
            r["customer_id"] = None; issues["orders.null_customer_id"] += 1
        elif y < 0.015:
            r["customer_id"] = "C99999"; issues["orders.orphan_customer_id"] += 1
        if rng.random() < 0.005:
            r["quantity"] = None; issues["orders.null_quantity"] += 1
        if rng.random() < 0.01:
            r["order_status"] = r["order_status"].lower(); issues["orders.status_case_inconsistent"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.02, "orders", issues)


def dirty_payments(rng, rows, issues):
    typos = {"SUCCESS": ["SUCESS", "success", "Success "], "FAILED": ["FAILD", "failed", "Failed"],
             "PENDING": ["pending"], "REFUNDED": ["refunded"]}
    out = []
    for r in rows:
        r = dict(r)
        ts = r["payment_ts"]
        if rng.random() < 0.02:
            r["payment_ts"] = ts.strftime("%d/%m/%Y %H:%M"); issues["payments.mixed_ts_format"] += 1
        else:
            r["payment_ts"] = ts.strftime("%Y-%m-%d %H:%M:%S")
        if rng.random() < 0.015:
            r["payment_status"] = rng.choice(typos[r["payment_status"]]); issues["payments.invalid_status"] += 1
        if rng.random() < 0.005:
            r["amount"] = -abs(r["amount"]); issues["payments.negative_amount"] += 1
        if rng.random() < 0.01:
            r["payment_method"] = None; issues["payments.null_method"] += 1
        if rng.random() < 0.005:
            r["order_id"] = "O999999"; issues["payments.orphan_order_id"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.015, "payments", issues)


def dirty_deliveries(rng, rows, issues):
    out = []
    for r in rows:
        r = dict(r)
        if r["delivered_date"] and rng.random() < 0.01:
            r["delivered_date"] = r["ship_date"] - timedelta(days=2); issues["deliveries.delivered_before_shipped"] += 1
        for col in ("ship_date", "expected_delivery_date", "delivered_date"):
            r[col] = fmt_date(rng, r[col], issues, "deliveries")
        if rng.random() < 0.02:
            r["carrier"] = None; issues["deliveries.null_carrier"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.015, "deliveries", issues)


def dirty_events(rng, rows, issues):
    out = []
    for r in rows:
        r = dict(r)
        if rng.random() < 0.003:
            r["event_ts"] = "not-a-timestamp"; issues["events.invalid_timestamp"] += 1
        if rng.random() < 0.01:
            r["event_type"] = r["event_type"].upper(); issues["events.event_type_case_inconsistent"] += 1
        if rng.random() < 0.005:
            r["session_id"] = None; issues["events.null_session_id"] += 1
        out.append(r)
    return add_duplicates(rng, out, 0.02, "events", issues)


# --------------------------------------------------------------------------
# Field orders (CSV headers)
# --------------------------------------------------------------------------
F_CUST = ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "signup_date", "segment"]
F_PROD = ["product_id", "product_name", "category", "brand", "price", "cost", "stock_qty", "created_date"]
F_ORD = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "discount_pct",
         "total_amount", "order_status", "channel"]
F_PAY = ["payment_id", "order_id", "payment_method", "payment_status", "amount", "currency", "payment_ts"]
F_DEL = ["delivery_id", "order_id", "carrier", "ship_date", "expected_delivery_date", "delivered_date",
         "delivery_status", "delivery_fee"]
F_CDC = ["order_id", "op_type", "order_status", "change_ts"]


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
def generate_all(output_dir, seed=42, n_customers=1200, n_products=1000, n_orders=5000, n_events=12000,
                 n_incr_orders=500, n_late_orders=60, n_incr_events=1500, n_new_customers=100,
                 n_cdc_updates=150, n_cdc_deletes=20):
    """Generate base + incremental datasets. Returns the generation report dict."""
    rng = random.Random(seed)
    out = Path(output_dir)
    issues = Counter()
    counts = {}

    # ---- Base batch ----
    customers = make_customers(rng, n_customers, 0, date(2023, 1, 1), date(2025, 5, 31))
    cust_w = [rng.paretovariate(1.8) for _ in customers]  # heavy buyers vs. occasional buyers
    products = make_products(rng, n_products)
    orders = make_orders(rng, customers, cust_w, products, n_orders, BASE_START, BASE_END, 0)
    payments = make_payments(rng, orders, 0)
    deliveries = make_deliveries(rng, orders, 0)
    events = make_events(rng, n_events, BASE_START, BASE_END, customers, cust_w, products, 0)

    for name, fields, rows in [
        ("customers.csv", F_CUST, dirty_customers(rng, customers, issues)),
        ("products.csv", F_PROD, dirty_products(rng, products, issues)),
        ("orders.csv", F_ORD, dirty_orders(rng, orders, issues)),
        ("payments.csv", F_PAY, dirty_payments(rng, payments, issues)),
        ("deliveries.csv", F_DEL, dirty_deliveries(rng, deliveries, issues)),
    ]:
        write_csv(out / name, fields, rows)
        counts[name] = len(rows)
    ev = dirty_events(rng, events, issues)
    write_jsonl(out / "website_events.json", ev)
    counts["website_events.json"] = len(ev)

    # ---- Incremental batch_01 (July 2025): new + late-arriving + CDC ----
    inc = out / "incremental" / "batch_01"
    new_cust = make_customers(rng, n_new_customers, n_customers, date(2025, 6, 1), date(2025, 7, 20))
    pool = customers + new_cust
    pool_w = cust_w + [rng.paretovariate(1.8) for _ in new_cust]

    new_orders = make_orders(rng, pool, pool_w, products, n_incr_orders, INCR_START, INCR_END, n_orders)
    late_orders = make_orders(rng, customers, cust_w, products, n_late_orders, LATE_START, LATE_END,
                              n_orders + n_incr_orders)  # old order_dates arriving a month late
    b_orders = new_orders + late_orders
    b_pay = make_payments(rng, b_orders, len(payments) + 100)
    b_del = make_deliveries(rng, b_orders, len(deliveries) + 100)
    b_events = make_events(rng, n_incr_events, INCR_START, INCR_END, pool, pool_w, products, n_events)
    b_events += make_events(rng, 150, LATE_START, LATE_END, customers, cust_w, products, n_events + n_incr_events)
    issues_b = Counter()  # batch issues are tracked separately from the base batch

    for name, fields, rows in [
        ("customers.csv", F_CUST, dirty_customers(rng, new_cust, issues_b)),
        ("orders.csv", F_ORD, dirty_orders(rng, b_orders, issues_b)),
        ("payments.csv", F_PAY, dirty_payments(rng, b_pay, issues_b)),
        ("deliveries.csv", F_DEL, dirty_deliveries(rng, b_del, issues_b)),
    ]:
        write_csv(inc / name, fields, rows)
        counts[f"incremental/batch_01/{name}"] = len(rows)
    ev_b = dirty_events(rng, b_events, issues_b)
    write_jsonl(inc / "website_events.json", ev_b)
    counts["incremental/batch_01/website_events.json"] = len(ev_b)

    # CDC feed: status updates (U) and deletions (D) against ALREADY-LOADED base orders
    open_orders = [o for o in orders if o["order_status"] in ("Placed", "Shipped")]
    movable = [o for o in orders if o["order_status"] in ("Delivered", "Shipped", "Placed")]
    cdc = []
    nxt = {"Placed": "Shipped", "Shipped": "Delivered", "Delivered": "Returned"}
    for o in rng.sample(movable, min(n_cdc_updates, len(movable))):
        cdc.append(dict(order_id=o["order_id"], op_type="U", order_status=nxt[o["order_status"]],
                        change_ts=datetime.combine(INCR_START + timedelta(days=rng.randint(0, 29)),
                                                   dtime(rng.randint(0, 23), rng.randint(0, 59), 0))
                        .strftime("%Y-%m-%d %H:%M:%S")))
    for o in rng.sample([o for o in orders if o["order_status"] == "Cancelled"], n_cdc_deletes):
        cdc.append(dict(order_id=o["order_id"], op_type="D", order_status=None,
                        change_ts=datetime.combine(INCR_END, dtime(23, 0, 0)).strftime("%Y-%m-%d %H:%M:%S")))
    rng.shuffle(cdc)
    write_csv(inc / "orders_cdc.csv", F_CDC, cdc)
    counts["incremental/batch_01/orders_cdc.csv"] = len(cdc)

    report = {"seed": seed, "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
              "row_counts": counts, "injected_issues_base_batch": dict(sorted(issues.items())),
              "injected_issues_incremental_batch_01": dict(sorted(issues_b.items())),
              "notes": ["Rows counts include injected duplicate rows.",
                        "Anonymous website events (customer_id null) are realistic, not an injected issue.",
                        f"batch_01 contains {n_late_orders} late-arriving orders dated {LATE_START}..{LATE_END}."]}
    (out / "_generation_report.json").write_text(json.dumps(report, indent=2))
    return report


def main():
    ap = argparse.ArgumentParser(description="Generate RetailPulse synthetic datasets")
    ap.add_argument("--output", default="datasets", help="output folder (default: datasets)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--customers", type=int, default=1200)
    ap.add_argument("--products", type=int, default=1000)
    ap.add_argument("--orders", type=int, default=5000)
    ap.add_argument("--events", type=int, default=12000)
    a = ap.parse_args()
    rep = generate_all(a.output, a.seed, a.customers, a.products, a.orders, a.events)
    print(f"Generated datasets in '{a.output}' (seed={a.seed})")
    for k, v in rep["row_counts"].items():
        print(f"  {k:<48}{v:>8,}")
    print(f"Injected issue types (base batch): {len(rep['injected_issues_base_batch'])}")


if __name__ == "__main__":
    main()
