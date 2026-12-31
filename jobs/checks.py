"""Post-dbt checks and exports, using DuckDB.

  python jobs/checks.py reconcile --ds 2018-07-01   # every order that landed reached fct_orders
  python jobs/checks.py export                       # write Gold tables to lake/gold/*.parquet for Power BI
"""
import argparse

import duckdb

from common import LAKE, WAREHOUSE_DB

EXPORT = ["fct_orders", "fct_order_items", "fct_reviews", "dim_customer", "dim_product", "dim_seller", "dim_date",
          "mart_seller_performance", "mart_daily_sales", "mart_delivery_by_state"]


def reconcile(ds: str) -> tuple[int, int, int]:
    """Distinct orders landed for the day minus quarantined ones must equal fct_orders rows for the day."""
    partition = LAKE / "bronze" / "orders" / f"_ingest_date={ds}"
    con = duckdb.connect(str(WAREHOUSE_DB), read_only=True)
    try:
        landed = 0
        if partition.exists():
            landed = con.execute(
                f"select count(distinct order_id) from read_parquet('{partition}/*.parquet')"
            ).fetchone()[0]
        quarantined = con.execute(
            f"select count(*) from read_parquet('{LAKE}/silver/_quarantine_orders/*.parquet') "
            "where _ingest_date = cast(? as date)", [ds]).fetchone()[0]
        in_fact = con.execute("select count(*) from marts.fct_orders where ingest_date = cast(? as date)",
                              [ds]).fetchone()[0]
    finally:
        con.close()
    if landed - quarantined != in_fact:
        raise SystemExit(f"Reconciliation FAILED for {ds}: {landed} landed - {quarantined} quarantined "
                         f"!= {in_fact} in fct_orders")
    return landed, quarantined, in_fact


def export() -> None:
    out = LAKE / "gold"
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(WAREHOUSE_DB), read_only=True)
    try:
        for table in EXPORT:
            con.execute(f"copy (select * from marts.{table}) to '{out / table}.parquet' (format parquet)")
    finally:
        con.close()
    print(f"exported {len(EXPORT)} tables to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["reconcile", "export"])
    ap.add_argument("--ds")
    args = ap.parse_args()
    if args.command == "reconcile":
        landed, quarantined, in_fact = reconcile(args.ds)
        print(f"reconciled {args.ds}: {landed} landed - {quarantined} quarantined = {in_fact} in fct_orders")
    else:
        export()
