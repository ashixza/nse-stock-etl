"""Pure PySpark transformations (no I/O) so they can be unit-tested locally."""
from pyspark.sql import DataFrame, Window, functions as F

VALID_STATUS = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]


def clean_orders(df: DataFrame) -> DataFrame:
    """Standardise types/text. Does not drop anything."""
    return (
        df.withColumn("order_id", F.trim("order_id"))
        .withColumn("customer_id", F.trim("customer_id"))
        .withColumn("product_id", F.trim("product_id"))
        .withColumn("status", F.upper(F.trim("status")))
        # try_cast -> bad values become NULL (not an error) even with ANSI mode on
        .withColumn("quantity", F.expr("try_cast(quantity AS int)"))
        .withColumn("unit_price", F.expr("try_cast(unit_price AS decimal(12,2))"))
        .withColumn("order_ts", F.expr("try_cast(order_ts AS timestamp)"))
        .withColumn("updated_at", F.expr("try_cast(updated_at AS timestamp)"))
    )


def split_valid_invalid(df: DataFrame):
    """Return (valid, quarantined). Quarantined rows get a `dq_reason` column."""
    reason = (
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), "missing_order_id")
        .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing_customer_id")
        .when(F.col("order_ts").isNull(), "bad_timestamp")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "bad_quantity")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "bad_price")
        .when(~F.col("status").isin(VALID_STATUS), "bad_status")
    )
    flagged = df.withColumn("dq_reason", reason)
    return flagged.filter("dq_reason IS NULL").drop("dq_reason"), flagged.filter("dq_reason IS NOT NULL")


def dedupe_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep only the most recent record per key."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_order_amount(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("order_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)"))
        .withColumn("order_date", F.to_date("order_ts"))
    )


def daily_sales(orders: DataFrame) -> DataFrame:
    """Revenue excludes cancelled/returned orders."""
    ok = orders.filter(~F.col("status").isin("CANCELLED", "RETURNED"))
    return ok.groupBy("order_date").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("order_amount").alias("revenue"),
    )


def customer_summary(orders: DataFrame) -> DataFrame:
    ok = orders.filter(~F.col("status").isin("CANCELLED", "RETURNED"))
    return ok.groupBy("customer_id").agg(
        F.count("order_id").alias("orders"),
        F.sum("order_amount").alias("lifetime_value"),
        F.min("order_date").alias("first_order"),
        F.max("order_date").alias("last_order"),
    )


def top_products(orders: DataFrame, products: DataFrame, n: int = 10) -> DataFrame:
    ok = orders.filter(~F.col("status").isin("CANCELLED", "RETURNED"))
    agg = ok.groupBy("product_id").agg(F.sum("quantity").alias("units"), F.sum("order_amount").alias("revenue"))
    j = agg.join(products.select("product_id", "product_name", "category"), "product_id", "left")
    return j.orderBy(F.col("revenue").desc()).limit(n)
