"""Silver cleaning rules: each test feeds tiny hand-written Bronze rows and checks the exact outcome."""
from datetime import date

from src.ingestion.schemas import CSV_COLUMNS
from src.transformations.silver import (clean_customers, clean_deliveries, clean_events, clean_orders,
                                        clean_payments, clean_products)
from src.validation.rules import META_COLS

AS_OF = "2025-06-30"


def bronze(spark, table, rows):
    cols = CSV_COLUMNS[table] + META_COLS
    data = [tuple(r.get(c, "x") if c in META_COLS else r.get(c) for c in cols) for r in rows]
    return spark.createDataFrame(data, ", ".join(f"{c} string" for c in cols))


def reasons(rej):
    return sorted(r["reject_reason"] for r in rej.collect())


def test_customers_dedupe_email_dates_and_null_key(spark):
    rows = [
        dict(customer_id="C1", email="a@x.com", signup_date="2024-01-05", city="Delhi"),
        dict(customer_id="C1", email="A@X.COM", signup_date="2024-01-05", city="Delhi"),   # duplicate key
        dict(customer_id="C2", email="bob.gmail.com", signup_date="15/03/2024", city=None),  # bad email, d/m/Y date
        dict(customer_id=None, email="z@x.com", signup_date="2024-01-01"),                 # null key
        dict(customer_id="C4", email="d@x.com", signup_date="31-31-2024"),                 # unparseable date
    ]
    clean, rej = clean_customers(bronze(spark, "customers", rows), AS_OF)
    got = {r["customer_id"]: r for r in clean.collect()}
    assert set(got) == {"C1", "C2"}
    assert got["C2"]["email"] is None and got["C2"]["email_status"] == "invalid_format"   # kept, email NULLed
    assert got["C2"]["signup_date"] == date(2024, 3, 15)
    assert got["C2"]["city"] == "Unknown"
    assert got["C1"]["email"] == "a@x.com"
    assert reasons(rej) == ["DUPLICATE_KEY", "INVALID_SIGNUP_DATE", "NULL_CUSTOMER_ID"]
    assert clean.count() + rej.count() == 5          # nothing silently lost


def test_products_invalid_price_and_category_default(spark):
    rows = [dict(product_id="P1", price="99.5", category=None), dict(product_id="P2", price="N/A"),
            dict(product_id="P3", price="-5"), dict(product_id="P1", price="99.5")]
    clean, rej = clean_products(bronze(spark, "products", rows))
    assert [r["product_id"] for r in clean.collect()] == ["P1"]
    assert clean.first()["category"] == "Uncategorized"
    assert reasons(rej) == ["DUPLICATE_KEY", "INVALID_PRICE", "INVALID_PRICE"]


def test_orders_rules_and_foreign_keys(spark):
    base = dict(customer_id="C1", product_id="P1", quantity="2", unit_price="10", discount_pct="0")
    rows = [
        dict(base, order_id="O1", order_date="2025-01-10", total_amount="20", order_status="delivered"),   # ok, status normalised
        dict(base, order_id="O2", order_date="10/02/2025", total_amount="-20", order_status="Delivered"),  # negative
        dict(base, order_id="O3", order_date="2025-01-11", total_amount="abc", order_status="Delivered"),  # non numeric
        dict(base, order_id="O4", order_date="2026-05-01", total_amount="20", order_status="Delivered"),   # after as-of
        dict(base, order_id="O5", order_date="2025-01-12", total_amount="20", order_status="Teleported"),  # bad status
        dict(base, order_id="O6", order_date="2025-01-12", total_amount="20", order_status="Placed", customer_id="C999"),  # orphan
        dict(base, order_id="O1", order_date="2025-01-10", total_amount="20", order_status="delivered"),   # duplicate
        dict(base, order_id="O7", order_date="2025-01-12", total_amount="20", order_status="Placed", customer_id=None),
    ]
    customers = spark.createDataFrame([("C1",)], "customer_id string")
    products = spark.createDataFrame([("P1",)], "product_id string")
    clean, rej = clean_orders(bronze(spark, "orders", rows), customers, products, AS_OF)
    assert [r["order_id"] for r in clean.collect()] == ["O1"]
    o1 = clean.first()
    assert o1["order_status"] == "Delivered" and o1["is_revenue_order"] is True and o1["order_month"] == date(2025, 1, 1)
    assert reasons(rej) == sorted(["NON_POSITIVE_AMOUNT", "NON_NUMERIC_AMOUNT", "ORDER_DATE_AFTER_AS_OF_DATE",
                                   "INVALID_STATUS", "CUSTOMER_NOT_IN_SILVER", "DUPLICATE_KEY", "NULL_CUSTOMER_ID"])
    assert clean.count() + rej.count() == len(rows)


def test_payments_status_typos_amounts_and_fk(spark):
    rows = [
        dict(payment_id="P1", order_id="O1", payment_status="SUCESS", amount="20", payment_ts="2025-01-10 10:00:00"),
        dict(payment_id="P2", order_id="O1", payment_status="failed ", amount="20", payment_ts="10/01/2025 10:05"),
        dict(payment_id="P3", order_id="O1", payment_status="WHAT", amount="20", payment_ts="2025-01-10 10:00:00"),
        dict(payment_id="P4", order_id="O1", payment_status="SUCCESS", amount="-1", payment_ts="2025-01-10 10:00:00"),
        dict(payment_id="P5", order_id="O999", payment_status="SUCCESS", amount="5", payment_ts="2025-01-10 10:00:00"),
        dict(payment_id="P6", order_id="O1", payment_status="SUCCESS", amount="5", payment_ts="garbage"),
    ]
    orders = spark.createDataFrame([("O1",)], "order_id string")
    clean, rej = clean_payments(bronze(spark, "payments", rows), orders)
    got = {r["payment_id"]: r for r in clean.collect()}
    assert set(got) == {"P1", "P2"}
    assert got["P1"]["payment_status"] == "SUCCESS" and got["P2"]["payment_status"] == "FAILED"
    ts = {
    r["payment_id"]: r["ts"]
    for r in clean.selectExpr(
        "payment_id",
        "date_format(payment_ts, 'yyyy-MM-dd HH:mm') AS ts"
    ).collect()
}

    assert ts["P2"] == "2025-01-10 10:05"               # d/m/Y H:M timestamp parsed
    assert got["P1"]["payment_method"] == "Unknown"
    assert reasons(rej) == sorted(["INVALID_PAYMENT_STATUS", "NON_POSITIVE_AMOUNT", "ORDER_NOT_IN_SILVER", "INVALID_PAYMENT_TS"])


def test_deliveries_metrics_and_inconsistent_dates(spark):
    rows = [
        dict(delivery_id="D1", order_id="O1", ship_date="2025-01-02", expected_delivery_date="2025-01-05",
             delivered_date="2025-01-07", delivery_status="Delivered"),                      # 2 days late
        dict(delivery_id="D2", order_id="O1", ship_date="2025-01-02", expected_delivery_date="2025-01-05",
             delivered_date=None, delivery_status="In Transit"),                            # not delivered yet is valid
        dict(delivery_id="D3", order_id="O1", ship_date="2025-01-10", expected_delivery_date="2025-01-12",
             delivered_date="2025-01-08", delivery_status="Delivered"),                      # before shipped
        dict(delivery_id="D4", order_id="O1", ship_date="2025-01-02", expected_delivery_date="2025-01-05",
             delivered_date="never", delivery_status="Delivered"),                           # unparseable
    ]
    orders = spark.createDataFrame([("O1",)], "order_id string")
    clean, rej = clean_deliveries(bronze(spark, "deliveries", rows), orders)
    got = {r["delivery_id"]: r for r in clean.collect()}
    assert set(got) == {"D1", "D2"}
    assert (got["D1"]["delivery_days"], got["D1"]["delay_days"], got["D1"]["is_late"]) == (5, 2, True)
    assert got["D2"]["is_late"] is None and got["D2"]["delivered_date"] is None
    assert reasons(rej) == ["DELIVERED_BEFORE_SHIPPED", "INVALID_DELIVERED_DATE"]


def test_events_timestamp_type_and_session(spark):
    from pyspark.sql.types import StringType, StructField, StructType
    cols = ["event_id", "session_id", "customer_id", "event_type", "product_id", "event_ts", "page_url"]
    dev = StructType([StructField("type", StringType()), StructField("os", StringType())])
    from src.ingestion.schemas import EVENTS_SCHEMA
    meta = [("_source_file", "x"), ("_ingestion_ts", "x"), ("_batch_id", "x")]
    schema = EVENTS_SCHEMA
    for m, _ in meta:
        schema = schema.add(m, StringType())
    rows = [("E1", "S1", None, "PAGE_VIEW", None, "2025-01-10T10:00:00Z", "/home", ("mobile", "iOS"), "x", "x", "x"),
            ("E2", "S1", "C1", "search", None, "not-a-timestamp", "/s", ("mobile", "iOS"), "x", "x", "x"),
            ("E3", None, "C1", "search", None, "2025-01-10T10:00:00Z", "/s", ("mobile", "iOS"), "x", "x", "x"),
            ("E4", "S2", "C1", "dance", None, "2025-01-10T10:00:00Z", "/s", ("mobile", "iOS"), "x", "x", "x")]
    clean, rej = clean_events(spark.createDataFrame(rows, schema))
    e1 = clean.first()
    assert clean.count() == 1 and e1["event_type"] == "page_view" and e1["is_anonymous"] is True
    assert e1["device_type"] == "mobile" and e1["event_ts"].year == 2025
    assert reasons(rej) == sorted(["INVALID_EVENT_TS", "NULL_SESSION_ID", "INVALID_EVENT_TYPE"])
