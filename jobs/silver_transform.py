"""Silver: clean, type, deduplicate and validate everything in Bronze.

  python jobs/silver_transform.py

Rebuilt from all of Bronze on every run (the data is small, and a full rebuild is always consistent).
Bad orders are moved to lake/silver/_quarantine_orders with a reason instead of being deleted.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import LAKE, spark_session

TS = "yyyy-MM-dd HH:mm:ss"


def bronze(spark, table: str) -> DataFrame:
    return spark.read.parquet(str(LAKE / "bronze" / table))


def latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep one row per key: the most recently ingested copy."""
    w = Window.partitionBy(*keys).orderBy(F.col("_ingest_date").desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def blank_to_null(df: DataFrame) -> DataFrame:
    return df.select([F.when(F.trim(F.col(c)) == "", None).otherwise(F.col(c)).alias(c) for c in df.columns])


def ts(col: str):
    # Olist timestamps are local times with no time zone. Keep them that way (TIMESTAMP_NTZ), so dates
    # never shift depending on a reader's time zone setting.
    return F.to_timestamp_ntz(F.col(col), F.lit(TS))


def zip5(col: str):
    return F.lpad(F.col(col), 5, "0")


def clean_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = latest(blank_to_null(df), ["order_id"]).select(
        "order_id",
        "customer_id",
        F.lower(F.trim("order_status")).alias("order_status"),
        ts("order_purchase_timestamp").alias("purchased_at"),
        ts("order_approved_at").alias("approved_at"),
        ts("order_delivered_carrier_date").alias("shipped_at"),
        ts("order_delivered_customer_date").alias("delivered_at"),
        ts("order_estimated_delivery_date").alias("estimated_delivery_at"),
        F.to_date("_ingest_date").alias("_ingest_date"),
    )
    reason = (
        F.when(F.col("purchased_at").isNull(), "missing purchase timestamp")
        .when(F.col("delivered_at") < F.col("purchased_at"), "delivered before purchase")
        .when(F.col("customer_id").isNull(), "missing customer")
    )
    df = df.withColumn("_reject_reason", reason)
    good = df.where("_reject_reason is null").drop("_reject_reason")
    bad = df.where("_reject_reason is not null")
    return good, bad


def build(spark) -> dict:
    counts = {}

    orders, quarantine = clean_orders(bronze(spark, "orders"))
    good_ids = orders.select("order_id")

    items = latest(blank_to_null(bronze(spark, "order_items")), ["order_id", "order_item_id"]).select(
        "order_id",
        F.col("order_item_id").cast("int"),
        "product_id",
        "seller_id",
        ts("shipping_limit_date").alias("shipping_limit_at"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
        F.to_date("_ingest_date").alias("_ingest_date"),
    ).join(good_ids, "order_id", "left_semi")

    payments = latest(blank_to_null(bronze(spark, "payments")), ["order_id", "payment_sequential"]).select(
        "order_id",
        F.col("payment_sequential").cast("int"),
        "payment_type",
        F.col("payment_installments").cast("int"),
        F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
        F.to_date("_ingest_date").alias("_ingest_date"),
    ).join(good_ids, "order_id", "left_semi")

    # In Olist the same review_id can belong to more than one order, so the key is (review_id, order_id).
    reviews = latest(blank_to_null(bronze(spark, "reviews")), ["review_id", "order_id"]).select(
        "review_id",
        "order_id",
        F.col("review_score").cast("int"),
        F.col("review_comment_title").alias("comment_title"),
        F.col("review_comment_message").alias("comment_message"),
        ts("review_creation_date").alias("created_at"),
        ts("review_answer_timestamp").alias("answered_at"),
        F.to_date("_ingest_date").alias("_ingest_date"),
    ).join(good_ids, "order_id", "left_semi")

    customers = latest(blank_to_null(bronze(spark, "customers")), ["customer_id"]).select(
        "customer_id",
        "customer_unique_id",
        zip5("customer_zip_code_prefix").alias("zip_prefix"),
        F.lower(F.trim("customer_city")).alias("city"),
        F.upper(F.trim("customer_state")).alias("state"),
    )

    # Current version of each seller. version_date = when this version arrived (feeds the SCD2 snapshot).
    sellers = latest(blank_to_null(bronze(spark, "sellers")), ["seller_id"]).select(
        "seller_id",
        zip5("seller_zip_code_prefix").alias("zip_prefix"),
        F.lower(F.trim("seller_city")).alias("city"),
        F.upper(F.trim("seller_state")).alias("state"),
        F.to_timestamp_ntz(F.col("_ingest_date")).alias("version_date"),
    )

    translation = latest(blank_to_null(bronze(spark, "category_translation")), ["product_category_name"])
    products = (
        latest(blank_to_null(bronze(spark, "products")), ["product_id"])
        .join(translation.select("product_category_name", "product_category_name_english"),
              "product_category_name", "left")
        .select(
            "product_id",
            F.coalesce("product_category_name", F.lit("unknown")).alias("category_pt"),
            F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")).alias("category"),
            # Olist misspells "length" as "lenght" in the source columns.
            F.col("product_name_lenght").cast("int").alias("name_length"),
            F.col("product_description_lenght").cast("int").alias("description_length"),
            F.col("product_photos_qty").cast("int").alias("photos_qty"),
            F.col("product_weight_g").cast("int").alias("weight_g"),
            F.col("product_length_cm").cast("int").alias("length_cm"),
            F.col("product_height_cm").cast("int").alias("height_cm"),
            F.col("product_width_cm").cast("int").alias("width_cm"),
        )
    )

    # The geolocation file has many rows per zip prefix. Collapse to one point per zip.
    geo_raw = blank_to_null(bronze(spark, "geolocation"))
    geolocation = geo_raw.groupBy(zip5("geolocation_zip_code_prefix").alias("zip_prefix")).agg(
        F.round(F.avg(F.col("geolocation_lat").cast("double")), 6).alias("lat"),
        F.round(F.avg(F.col("geolocation_lng").cast("double")), 6).alias("lng"),
        F.min(F.lower("geolocation_city")).alias("city"),
        F.min(F.upper("geolocation_state")).alias("state"),
    )
    counts["geolocation_rows_in"] = geo_raw.count()

    tables = {
        "orders": orders, "_quarantine_orders": quarantine, "order_items": items, "payments": payments,
        "reviews": reviews, "customers": customers, "sellers": sellers, "products": products,
        "geolocation": geolocation,
    }
    for name, df in tables.items():
        df.coalesce(1).write.mode("overwrite").parquet(str(LAKE / "silver" / name))
        counts[name] = spark.read.parquet(str(LAKE / "silver" / name)).count()
    return counts


if __name__ == "__main__":
    session = spark_session("silver_transform")
    print("silver rows:", build(session))
    session.stop()
