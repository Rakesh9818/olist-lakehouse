"""Shared paths and the Spark session for the lakehouse jobs."""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
LAKE = Path(os.getenv("LAKE_DIR", ROOT / "data" / "lake"))
WAREHOUSE_DB = LAKE / "warehouse.duckdb"

DAILY_TABLES = ["orders", "order_items", "payments", "reviews"]
REFERENCE_TABLES = ["customers", "sellers", "products", "geolocation", "category_translation"]


def window() -> tuple[str, str]:
    data = json.loads((LANDING / "window.json").read_text())
    return data["start"], data["end"]


def spark_session(app: str):
    from pyspark.sql import SparkSession

    # Spark's Python workers must use the same Python as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName(app)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
