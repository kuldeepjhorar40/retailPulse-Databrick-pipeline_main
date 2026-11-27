"""Gold aggregations verified against numbers calculated by hand."""
from datetime import date

import pytest

from src.transformations import gold

ORDER_SCHEMA = ("order_id string, customer_id string, product_id string, order_date date, order_month date, quantity int, "
                "unit_price double, discount_pct double, total_amount double, order_status string, is_revenue_order boolean, "
                "channel string")


def o(oid, cust, prod, d, qty, amt, status, channel="Web"):
    return (oid, cust, prod, d, d.replace(day=1), qty, amt / qty, 0.0, float(amt), status, status in ("Delivered", "Shipped"), channel)


@pytest.fixture(scope="module")
def silver(spark):
    orders = spark.createDataFrame([
        o("O1", "A", "P1", date(2025, 1, 5), 1, 100, "Delivered"),
        o("O2", "B", "P2", date(2025, 1, 9), 2, 200, "Shipped"),
        o("O3", "A", "P1", date(2025, 1, 20), 1, 50, "Cancelled"),
        o("O4", "A", "P1", date(2025, 2, 3), 3, 150, "Delivered", "Mobile App"),
        o("O5", "C", "P2", date(2025, 2, 4), 1, 80, "Returned"),
    ], ORDER_SCHEMA)
    orders.createOrReplaceTempView("silver_orders")
    products = spark.createDataFrame([("P1", "Pen", "Stationery", "Zenix", 50.0), ("P2", "Mug", "Home", "Nova", 100.0)],
                                     "product_id string, product_name string, category string, brand string, price double")
    customers = spark.createDataFrame([
        ("A", "Asha", "K", "a@x.com", "Delhi", "Delhi", date(2024, 1, 1), "Regular"),
        ("B", "Bala", "M", None, "Pune", "MH", date(2024, 1, 1), "Premium"),
        ("C", "Chi", "N", None, "Pune", "MH", date(2024, 1, 1), "New"),
        ("D", "Dee", "P", None, "Pune", "MH", date(2024, 1, 1), "New")],
        "customer_id string, first_name string, last_name string, email string, city string, state string, signup_date date, segment string")
    return orders, products, customers


def test_monthly_revenue(spark, silver):
    rows = {r["month"]: r for r in gold.monthly_revenue(spark).collect()}
    jan, feb = rows["2025-01"], rows["2025-02"]
    assert (jan["total_orders"], jan["revenue_orders"], jan["cancelled_orders"], jan["revenue"]) == (3, 2, 1, 300.0)
    assert jan["avg_order_value"] == 150.0 and jan["mom_growth_pct"] is None
    assert (feb["revenue"], feb["returned_orders"]) == (150.0, 1)
    assert feb["mom_growth_pct"] == -50.0 and feb["cumulative_revenue"] == 450.0


def test_product_performance_and_ranking(silver):
    orders, products, _ = silver
    rows = {r["product_id"]: r for r in gold.product_performance(orders, products).collect()}
    assert (rows["P1"]["units_sold"], rows["P1"]["revenue"], rows["P1"]["revenue_rank"]) == (4, 250.0, 1)
    assert (rows["P2"]["units_sold"], rows["P2"]["revenue"], rows["P2"]["returned_orders"]) == (2, 200.0, 1)
    assert rows["P2"]["revenue_rank"] == 2


def test_customer_summary_ltv_tiers_and_no_purchases(silver):
    orders, _, customers = silver
    rows = {r["customer_id"]: r for r in gold.customer_summary(orders, customers, "2025-06-30").collect()}
    assert (rows["A"]["lifetime_value"], rows["A"]["total_orders"], rows["A"]["revenue_orders"]) == (250.0, 3, 2)
    assert rows["A"]["is_repeat_customer"] is True and rows["A"]["avg_order_value"] == 125.0
    assert rows["A"]["recency_days"] == (date(2025, 6, 30) - date(2025, 2, 3)).days
    assert rows["C"]["lifetime_value"] == 0.0 and rows["C"]["value_tier"] == "No purchases"   # only a returned order
    assert rows["D"]["total_orders"] == 0 and rows["D"]["value_tier"] == "No purchases"       # never ordered
    assert rows["A"]["value_tier"] == "Top 25%"


def test_payment_analytics_rates(spark):
    pay = spark.createDataFrame([
        (date(2025, 1, 1), "UPI", "SUCCESS", 100.0), (date(2025, 1, 1), "UPI", "SUCCESS", 50.0),
        (date(2025, 1, 1), "UPI", "FAILED", 40.0), (date(2025, 1, 1), "UPI", "PENDING", 10.0)],
        "payment_month date, payment_method string, payment_status string, amount double")
    r = gold.payment_analytics(pay).first()
    assert (r["attempts"], r["successful"], r["failed"], r["pending"]) == (4, 2, 1, 1)
    assert (r["success_rate_pct"], r["failure_rate_pct"], r["collected_amount"]) == (50.0, 25.0, 150.0)


def test_delivery_performance_on_time(spark):
    d = spark.createDataFrame([
        (date(2025, 1, 1), "BlueDart", "Delivered", date(2025, 1, 9), 4, 0, False, 40),
        (date(2025, 1, 1), "BlueDart", "Delivered", date(2025, 1, 9), 6, 2, True, 40),
        (date(2025, 1, 1), "BlueDart", "In Transit", None, None, None, None, 40)],
        "ship_month date, carrier string, delivery_status string, delivered_date date, delivery_days int, delay_days int, "
        "is_late boolean, delivery_fee int")
    r = gold.delivery_performance(d).first()
    assert (r["deliveries"], r["completed"], r["in_transit"], r["late_deliveries"]) == (3, 2, 1, 1)
    assert (r["avg_delivery_days"], r["on_time_pct"]) == (5.0, 50.0)


def test_retention_cohorts(spark, silver):
    rows = {(r["cohort"], r["months_since_first"]): r for r in gold.customer_retention(spark).collect()}
    # Jan cohort = A, B (cancelled O3 ignored); only A orders again in Feb -> 50%
    assert rows[("2025-01", 0)]["cohort_size"] == 2 and rows[("2025-01", 0)]["retention_pct"] == 100.0
    assert rows[("2025-01", 1)]["active_customers"] == 1 and rows[("2025-01", 1)]["retention_pct"] == 50.0
