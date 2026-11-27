"""Explicit schemas for the raw files.

Bronze keeps every CSV column as STRING on purpose: raw data contains values like 'N/A' or '31/12/2024'
that would be silently nulled if we let Spark cast them at read time. Typing happens in Silver, where bad
values are captured as rejected records instead of vanishing.
"""
from pyspark.sql.types import StringType, StructField, StructType

CSV_COLUMNS = {
    "customers": ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "signup_date", "segment"],
    "products": ["product_id", "product_name", "category", "brand", "price", "cost", "stock_qty", "created_date"],
    "orders": ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "discount_pct",
               "total_amount", "order_status", "channel"],
    "payments": ["payment_id", "order_id", "payment_method", "payment_status", "amount", "currency", "payment_ts"],
    "deliveries": ["delivery_id", "order_id", "carrier", "ship_date", "expected_delivery_date", "delivered_date",
                   "delivery_status", "delivery_fee"],
}


def csv_schema(table: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in CSV_COLUMNS[table]])


EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("device", StructType([StructField("type", StringType(), True),
                                      StructField("os", StringType(), True)]), True),
])
