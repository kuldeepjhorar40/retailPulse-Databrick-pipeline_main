"""SILVER layer: typed, validated, de-duplicated tables + one rejected-records table.

Every Bronze row ends up in exactly one place - the clean table or `rejected_records` - so
bronze_rows == silver_rows + rejected_rows (checked by the quality report). Nothing is silently dropped.
"""
from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import Settings
from src.utilities.logger import get_logger
from src.utilities.storage import Lakehouse
from src.validation.rules import (EMAIL_REGEX, META_COLS, apply_rules, clean_str, finalize, parse_date,
                                  parse_num, parse_ts, with_raw)

log = get_logger("silver")

ORDER_STATUSES = ["Placed", "Shipped", "Delivered", "Cancelled", "Returned"]
REVENUE_STATUSES = ["Delivered", "Shipped"]
PAYMENT_STATUSES = ["SUCCESS", "FAILED", "PENDING", "REFUNDED"]
EVENT_TYPES = ["page_view", "search", "product_view", "add_to_cart", "remove_from_cart", "checkout_start", "purchase"]


def _strip(df: DataFrame, cols: list[str]) -> DataFrame:
    for c in cols:
        df = df.withColumn(c, clean_str(c))
    return df


def _cols(*names) -> list:
    return [F.col(n) for n in names] + [F.col(m) for m in META_COLS]


def clean_customers(bronze: DataFrame, as_of: str):
    df = _strip(with_raw(bronze), ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "segment"])
    df = (df.withColumn("signup_date", parse_date("signup_date"))
            .withColumn("email", F.lower(F.col("email")))
            .withColumn("email_status", F.when(F.col("email").isNull(), "missing")
                                         .when(F.col("email").rlike(EMAIL_REGEX), "valid").otherwise("invalid_format"))
            # keep the customer (orders depend on them) but never keep a bad email value
            .withColumn("email", F.when(F.col("email_status") == "valid", F.col("email")))
            .withColumn("city", F.coalesce(F.col("city"), F.lit("Unknown")))
            .withColumn("segment", F.coalesce(F.col("segment"), F.lit("Regular"))))
    df = apply_rules(df, "customer_id", [
        ("NULL_CUSTOMER_ID", F.col("customer_id").isNull()),
        ("INVALID_SIGNUP_DATE", F.col("signup_date").isNull()),
        ("SIGNUP_AFTER_AS_OF_DATE", F.col("signup_date") > F.lit(as_of).cast("date"))])
    valid, rej = finalize(df, "customers")
    return valid.select(*_cols("customer_id", "first_name", "last_name", "email", "email_status", "phone", "city",
                               "state", "signup_date", "segment")), rej


def clean_products(bronze: DataFrame):
    df = _strip(with_raw(bronze), ["product_id", "product_name", "category", "brand"])
    df = (df.withColumn("price", parse_num("price")).withColumn("cost", parse_num("cost"))
            .withColumn("stock_qty", parse_num("stock_qty", "int")).withColumn("created_date", parse_date("created_date"))
            .withColumn("category", F.coalesce(F.col("category"), F.lit("Uncategorized"))))
    df = apply_rules(df, "product_id", [
        ("NULL_PRODUCT_ID", F.col("product_id").isNull()),
        ("INVALID_PRICE", F.col("price").isNull() | (F.col("price") <= 0))])
    valid, rej = finalize(df, "products")
    return valid.select(*_cols("product_id", "product_name", "category", "brand", "price", "cost", "stock_qty",
                               "created_date")), rej


def clean_orders(bronze: DataFrame, customers: DataFrame, products: DataFrame, as_of: str):
    df = _strip(with_raw(bronze), ["order_id", "customer_id", "product_id", "order_status", "channel"])
    df = (df.withColumn("order_date", parse_date("order_date"))
            .withColumn("quantity", parse_num("quantity", "int"))
            .withColumn("unit_price", parse_num("unit_price")).withColumn("discount_pct", parse_num("discount_pct"))
            .withColumn("total_amount", parse_num("total_amount"))
            .withColumn("order_status", F.initcap(F.lower(F.col("order_status")))))
    df = apply_rules(df, "order_id", [
        ("NULL_ORDER_ID", F.col("order_id").isNull()),
        ("NULL_CUSTOMER_ID", F.col("customer_id").isNull()),
        ("NULL_PRODUCT_ID", F.col("product_id").isNull()),
        ("INVALID_ORDER_DATE", F.col("order_date").isNull()),
        ("ORDER_DATE_AFTER_AS_OF_DATE", F.col("order_date") > F.lit(as_of).cast("date")),
        ("INVALID_QUANTITY", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("NON_NUMERIC_AMOUNT", F.col("total_amount").isNull()),
        ("NON_POSITIVE_AMOUNT", F.col("total_amount") <= 0),
        ("INVALID_STATUS", ~F.col("order_status").isin(ORDER_STATUSES) | F.col("order_status").isNull())])
    valid, rej = finalize(df, "orders", fks=[
        ("customer_id", customers, "customer_id", "CUSTOMER_NOT_IN_SILVER"),
        ("product_id", products, "product_id", "PRODUCT_NOT_IN_SILVER")])
    valid = (valid.withColumn("order_month", F.trunc("order_date", "month"))
                  .withColumn("is_revenue_order", F.col("order_status").isin(REVENUE_STATUSES)))
    return valid.select(*_cols("order_id", "customer_id", "product_id", "order_date", "order_month", "quantity",
                               "unit_price", "discount_pct", "total_amount", "order_status", "is_revenue_order",
                               "channel")), rej


def clean_payments(bronze: DataFrame, orders: DataFrame):
    df = _strip(with_raw(bronze), ["payment_id", "order_id", "payment_method", "payment_status", "currency"])
    status = F.upper(F.col("payment_status"))
    status = F.when(status == "SUCESS", "SUCCESS").when(status == "FAILD", "FAILED").otherwise(status)  # known typos
    df = (df.withColumn("payment_status", status).withColumn("amount", parse_num("amount"))
            .withColumn("payment_ts", parse_ts("payment_ts"))
            .withColumn("payment_method", F.coalesce(F.col("payment_method"), F.lit("Unknown"))))
    df = apply_rules(df, "payment_id", [
        ("NULL_PAYMENT_ID", F.col("payment_id").isNull()),
        ("NULL_ORDER_ID", F.col("order_id").isNull()),
        ("INVALID_PAYMENT_STATUS", ~F.col("payment_status").isin(PAYMENT_STATUSES) | F.col("payment_status").isNull()),
        ("NON_NUMERIC_AMOUNT", F.col("amount").isNull()),
        ("NON_POSITIVE_AMOUNT", F.col("amount") <= 0),
        ("INVALID_PAYMENT_TS", F.col("payment_ts").isNull())])
    valid, rej = finalize(df, "payments", fks=[("order_id", orders, "order_id", "ORDER_NOT_IN_SILVER")])
    valid = (valid.withColumn("payment_date", F.to_date("payment_ts"))
                  .withColumn("payment_month", F.trunc("payment_date", "month")))
    return valid.select(*_cols("payment_id", "order_id", "payment_method", "payment_status", "amount", "currency",
                               "payment_ts", "payment_date", "payment_month")), rej


def clean_deliveries(bronze: DataFrame, orders: DataFrame):
    df = _strip(with_raw(bronze), ["delivery_id", "order_id", "carrier", "delivery_status"])
    raw_delivered = F.col("delivered_date")  # before parsing: tells "missing" apart from "unparseable"
    df = (df.withColumn("_delivered_raw", raw_delivered)
            .withColumn("ship_date", parse_date("ship_date"))
            .withColumn("expected_delivery_date", parse_date("expected_delivery_date"))
            .withColumn("delivered_date", parse_date("delivered_date"))
            .withColumn("delivery_fee", parse_num("delivery_fee", "int"))
            .withColumn("carrier", F.coalesce(F.col("carrier"), F.lit("Unknown"))))
    df = apply_rules(df, "delivery_id", [
        ("NULL_DELIVERY_ID", F.col("delivery_id").isNull()),
        ("NULL_ORDER_ID", F.col("order_id").isNull()),
        ("INVALID_SHIP_DATE", F.col("ship_date").isNull()),
        ("INVALID_EXPECTED_DATE", F.col("expected_delivery_date").isNull()),
        ("INVALID_DELIVERED_DATE", F.col("_delivered_raw").isNotNull() & F.col("delivered_date").isNull()),
        ("DELIVERED_BEFORE_SHIPPED", F.col("delivered_date") < F.col("ship_date"))])
    valid, rej = finalize(df, "deliveries", fks=[("order_id", orders, "order_id", "ORDER_NOT_IN_SILVER")])
    valid = (valid.withColumn("delivery_days", F.datediff("delivered_date", "ship_date"))
                  .withColumn("delay_days", F.datediff("delivered_date", "expected_delivery_date"))
                  .withColumn("is_late", F.when(F.col("delivered_date").isNotNull(), F.col("delay_days") > 0))
                  .withColumn("ship_month", F.trunc("ship_date", "month")))
    return valid.select(*_cols("delivery_id", "order_id", "carrier", "ship_date", "ship_month", "expected_delivery_date",
                               "delivered_date", "delivery_status", "delivery_fee", "delivery_days", "delay_days",
                               "is_late")), rej


def clean_events(bronze: DataFrame):
    df = _strip(with_raw(bronze), ["event_id", "session_id", "customer_id", "event_type", "product_id", "page_url"])
    df = (df.withColumn("_ts_str", F.regexp_replace("event_ts", r"^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})Z$", "$1 $2"))
            .withColumn("event_ts", F.expr("try_to_timestamp(`_ts_str`, 'yyyy-MM-dd HH:mm:ss')"))
            .withColumn("event_type", F.lower(F.col("event_type")))
            .withColumn("device_type", F.col("device.type")).withColumn("device_os", F.col("device.os")))
    df = apply_rules(df, "event_id", [
        ("NULL_EVENT_ID", F.col("event_id").isNull()),
        ("INVALID_EVENT_TS", F.col("event_ts").isNull()),
        ("INVALID_EVENT_TYPE", ~F.col("event_type").isin(EVENT_TYPES) | F.col("event_type").isNull()),
        ("NULL_SESSION_ID", F.col("session_id").isNull())])
    valid, rej = finalize(df, "website_events")
    valid = (valid.withColumn("event_date", F.to_date("event_ts"))
                  .withColumn("is_anonymous", F.col("customer_id").isNull()))  # anonymous visitors are legitimate
    return valid.select(*_cols("event_id", "session_id", "customer_id", "is_anonymous", "event_type", "product_id",
                               "event_ts", "event_date", "page_url", "device_type", "device_os")), rej


def run_silver(spark: SparkSession, lh: Lakehouse, settings: Settings) -> dict[str, dict]:
    b = lambda t: lh.read("bronze", t)
    rejected: list[DataFrame] = []

    def persist(name, result):
        clean, rej = result
        lh.write(clean, "silver", name)
        rejected.append(rej.cache() if False else rej)
        return lh.read("silver", name)  # downstream FK checks use the persisted table (also cuts lineage)

    customers = persist("customers", clean_customers(b("customers"), settings.as_of_date))
    products = persist("products", clean_products(b("products")))
    orders = persist("orders", clean_orders(b("orders"), customers, products, settings.as_of_date))
    persist("payments", clean_payments(b("payments"), orders))
    persist("deliveries", clean_deliveries(b("deliveries"), orders))
    persist("website_events", clean_events(b("website_events")))

    lh.write(reduce(DataFrame.unionByName, rejected), "silver", "rejected_records")
    log.info("Silver complete.")
    return {}
