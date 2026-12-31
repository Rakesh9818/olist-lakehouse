"""Bronze: store one day's landing files as Parquet, exactly as delivered, plus load metadata.

  python jobs/bronze_ingest.py --ds 2018-07-01

Each table is written to lake/bronze/<table>/_ingest_date=<ds>/. Rerunning a day replaces only that
day's partition, so retries and backfills are safe. Reference tables load on the first day of the
window; seller changes load on the day they arrive.
"""
import argparse
import shutil

from pyspark.sql import functions as F

from common import DAILY_TABLES, LAKE, LANDING, REFERENCE_TABLES, spark_session, window


def read_csv(spark, path):
    # Everything as text in Bronze: no type guessing, nothing lost. multiLine handles review comments
    # that contain line breaks.
    return spark.read.csv(str(path), header=True, inferSchema=False, multiLine=True, escape='"')


def write_partition(df, table: str, ds: str, source: str) -> int:
    target = LAKE / "bronze" / table / f"_ingest_date={ds}"
    df = df.withColumn("_source_file", F.lit(source)).withColumn("_ingested_at", F.current_timestamp())
    df.coalesce(1).write.mode("overwrite").parquet(str(target))
    return df.count()


def ingest(ds: str) -> dict:
    spark = spark_session("bronze_ingest")
    start, _ = window()
    files = {t: LANDING / "daily" / ds / f"{t}.csv" for t in DAILY_TABLES}
    if ds == start:
        files.update({t: LANDING / "reference" / f"{t}.csv" for t in REFERENCE_TABLES})
    seller_changes = LANDING / "changes" / ds / "sellers.csv"
    if seller_changes.exists():
        files["sellers"] = seller_changes

    counts = {}
    for table, path in files.items():
        partition = LAKE / "bronze" / table / f"_ingest_date={ds}"
        if path.exists():
            counts[table] = write_partition(read_csv(spark, path), table, ds, path.name)
        else:
            shutil.rmtree(partition, ignore_errors=True)  # nothing arrived today; keep reruns consistent
            counts[table] = 0
    spark.stop()
    return counts


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    result = ingest(ap.parse_args().ds)
    print("bronze rows:", result)
