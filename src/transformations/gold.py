"""GOLD layer: business-ready tables. Mix of Spark SQL (time-series / cohorts) and the DataFrame API
(joins + aggregations) - both compile to the same Spark plan.

Revenue definition: total_amount of orders with status Delivered or Shipped.
Cancelled, Returned and Placed (unpaid/unfulfilled) orders are excluded from revenue but counted in order stats.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import Settings
from src.utilities.logger import get_logger
from src.utilities.storage import Lakehouse

log = get_logger("gold")


def _sum_if(cond, value=None):
    return F.sum(F.when(cond, F.lit(1) if value is None else value).otherwise(0))


def monthly_revenue(spark: SparkSession) -> DataFrame:
    return spark.sql("""
        WITH m AS (
          SELECT order_month,
                 COUNT(*)                                                       AS total_orders,
                 SUM(CASE WHEN order_status = 'Delivered' THEN 1 ELSE 0 END)    AS delivered_orders,
                 SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END)    AS cancelled_orders,
                 SUM(CASE WHEN order_status = 'Returned'  THEN 1 ELSE 0 END)    AS returned_orders,
                 SUM(CASE WHEN is_revenue_order THEN 1 ELSE 0 END)              AS revenue_orders,
                 ROUND(SUM(CASE WHEN is_revenue_order THEN total_amount ELSE 0 END), 2) AS revenue
          FROM silver_orders GROUP BY order_month)
        SELECT date_format(order_month, 'yyyy-MM') AS month, order_month, total_orders, delivered_orders,
               cancelled_orders, returned_orders, revenue_orders, revenue,
               ROUND(revenue / NULLIF(revenue_orders, 0), 2) AS avg_order_value,
               ROUND(100 * (revenue - LAG(revenue) OVER (ORDER BY order_month))
                         / NULLIF(LAG(revenue) OVER (ORDER BY order_month), 0), 2) AS mom_growth_pct,
               ROUND(SUM(revenue) OVER (ORDER BY order_month), 2) AS cumulative_revenue
        FROM m ORDER BY order_month""")


def product_performance(orders: DataFrame, products: DataFrame) -> DataFrame:
    sales = (orders.groupBy("product_id").agg(
        _sum_if(F.col("is_revenue_order"), F.col("quantity")).alias("units_sold"),
        _sum_if(F.col("is_revenue_order")).alias("revenue_orders"),
        F.round(_sum_if(F.col("is_revenue_order"), F.col("total_amount")), 2).alias("revenue"),
        F.round(F.avg("discount_pct"), 2).alias("avg_discount_pct"),
        _sum_if(F.col("order_status") == "Returned").alias("returned_orders")))
    df = products.select("product_id", "product_name", "category", "brand", "price").join(sales, "product_id", "inner")
    return (df.withColumn("revenue_rank", F.dense_rank().over(Window.orderBy(F.desc("revenue"))))
              .withColumn("category_rank", F.dense_rank().over(Window.partitionBy("category").orderBy(F.desc("revenue"))))
              .orderBy("revenue_rank"))


def customer_summary(orders: DataFrame, customers: DataFrame, as_of: str) -> DataFrame:
    agg = orders.groupBy("customer_id").agg(
        F.count("*").alias("total_orders"),
        _sum_if(F.col("is_revenue_order")).alias("revenue_orders"),
        _sum_if(F.col("order_status") == "Cancelled").alias("cancelled_orders"),
        F.round(_sum_if(F.col("is_revenue_order"), F.col("total_amount")), 2).alias("lifetime_value"),
        F.min("order_date").alias("first_order_date"), F.max("order_date").alias("last_order_date"))
    df = (customers.join(agg, "customer_id", "left")
          .fillna(0, ["total_orders", "revenue_orders", "cancelled_orders", "lifetime_value"])
          .withColumn("customer_name", F.concat_ws(" ", "first_name", "last_name"))
          .withColumn("avg_order_value", F.round(F.col("lifetime_value") / F.when(F.col("revenue_orders") != 0, F.col("revenue_orders")), 2))
          .withColumn("recency_days", F.datediff(F.lit(as_of).cast("date"), F.col("last_order_date")))
          .withColumn("is_repeat_customer", F.col("revenue_orders") >= 2))
    buyers = F.col("lifetime_value") > 0
    tier = F.ntile(4).over(Window.partitionBy(buyers).orderBy(F.desc("lifetime_value")))
    df = df.withColumn("_q", tier).withColumn(
        "value_tier", F.when(~buyers, "No purchases").when(F.col("_q") == 1, "Top 25%").when(F.col("_q") == 2, "Upper-mid")
                       .when(F.col("_q") == 3, "Lower-mid").otherwise("Bottom 25%"))
    return df.select("customer_id", "customer_name", "email", "city", "state", "segment", "signup_date",
                     "total_orders", "revenue_orders", "cancelled_orders", "lifetime_value", "avg_order_value",
                     "first_order_date", "last_order_date", "recency_days", "is_repeat_customer",
                     "value_tier").orderBy(F.desc("lifetime_value"))


def payment_analytics(payments: DataFrame) -> DataFrame:
    s = F.col("payment_status")
    df = payments.groupBy("payment_month", "payment_method").agg(
        F.count("*").alias("attempts"),
        _sum_if(s == "SUCCESS").alias("successful"), _sum_if(s == "FAILED").alias("failed"),
        _sum_if(s == "PENDING").alias("pending"), _sum_if(s == "REFUNDED").alias("refunded"),
        F.round(_sum_if(s == "SUCCESS", F.col("amount")), 2).alias("collected_amount"),
        F.round(_sum_if(s == "FAILED", F.col("amount")), 2).alias("failed_amount"),
        F.round(_sum_if(s == "REFUNDED", F.col("amount")), 2).alias("refunded_amount"))
    return (df.withColumn("success_rate_pct", F.round(100 * F.col("successful") / F.col("attempts"), 2))
              .withColumn("failure_rate_pct", F.round(100 * F.col("failed") / F.col("attempts"), 2))
              .withColumn("month", F.date_format("payment_month", "yyyy-MM")).orderBy("payment_month", "payment_method"))


def delivery_performance(deliveries: DataFrame) -> DataFrame:
    done = F.col("delivered_date").isNotNull()
    df = deliveries.groupBy("ship_month", "carrier").agg(
        F.count("*").alias("deliveries"),
        _sum_if(done).alias("completed"),
        _sum_if(F.col("delivery_status") == "In Transit").alias("in_transit"),
        _sum_if(F.col("delivery_status") == "Returned").alias("returned"),
        F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
        F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
        _sum_if(F.col("is_late") == True).alias("late_deliveries"),   # noqa: E712
        _sum_if(F.col("is_late") == False).alias("on_time_deliveries"),  # noqa: E712
        F.round(F.avg("delivery_fee"), 2).alias("avg_delivery_fee"))
    return (df.withColumn("on_time_pct", F.round(100 * F.col("on_time_deliveries") / F.when(F.col("completed") != 0, F.col("completed")), 2))
              .withColumn("month", F.date_format("ship_month", "yyyy-MM")).orderBy("ship_month", "carrier"))


def customer_retention(spark: SparkSession) -> DataFrame:
    return spark.sql("""
        WITH cust_months AS (
          SELECT customer_id, order_month FROM silver_orders WHERE order_status <> 'Cancelled'
          GROUP BY customer_id, order_month),
        first_month AS (SELECT customer_id, MIN(order_month) AS cohort_month FROM cust_months GROUP BY customer_id),
        activity AS (
          SELECT f.cohort_month, CAST(months_between(c.order_month, f.cohort_month) AS INT) AS months_since_first,
                 COUNT(DISTINCT c.customer_id) AS active_customers
          FROM cust_months c JOIN first_month f ON c.customer_id = f.customer_id GROUP BY 1, 2),
        sizes AS (SELECT cohort_month, COUNT(*) AS cohort_size FROM first_month GROUP BY cohort_month)
        SELECT date_format(a.cohort_month, 'yyyy-MM') AS cohort, a.months_since_first, a.active_customers,
               s.cohort_size, ROUND(100 * a.active_customers / s.cohort_size, 2) AS retention_pct
        FROM activity a JOIN sizes s ON a.cohort_month = s.cohort_month
        ORDER BY a.cohort_month, a.months_since_first""")


def order_trends(spark: SparkSession) -> DataFrame:
    return spark.sql("""
        SELECT date_format(order_month, 'yyyy-MM') AS month, channel, COUNT(*) AS orders,
               SUM(quantity) AS units, ROUND(SUM(CASE WHEN is_revenue_order THEN total_amount ELSE 0 END), 2) AS revenue,
               ROUND(AVG(total_amount), 2) AS avg_order_value
        FROM silver_orders GROUP BY order_month, channel ORDER BY order_month, channel""")


def run_gold(spark: SparkSession, lh: Lakehouse, settings: Settings) -> dict[str, int]:
    s = {t: lh.read("silver", t) for t in ["customers", "products", "orders", "payments", "deliveries"]}
    for t, df in s.items():
        df.createOrReplaceTempView(f"silver_{t}")  # lets the SQL-based gold tables read silver by name
    tables = {
        "monthly_revenue": monthly_revenue(spark),
        "product_performance": product_performance(s["orders"], s["products"]),
        "customer_summary": customer_summary(s["orders"], s["customers"], settings.as_of_date),
        "payment_analytics": payment_analytics(s["payments"]),
        "delivery_performance": delivery_performance(s["deliveries"]),
        "customer_retention": customer_retention(spark),
        "order_trends": order_trends(spark)}
    counts = {name: lh.write(df, "gold", name) for name, df in tables.items()}
    log.info("Gold complete: %s", counts)
    return counts
