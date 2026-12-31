"""Turn the Olist CSVs into daily "landing" drops, the way a source system would deliver them.

  python scripts/prepare_landing.py data/olist --end 2018-08-31 --days 60

- Orders, their items and their payments land on the order's purchase day.
- Reviews land on the day the review was created (they arrive after delivery, like in real life).
- Anything before the window lands on the first day as the initial history load.
- Reference tables (customers, sellers, products, geolocation, categories) land once, on the first day.
- SIMULATED change: a few sellers "move" mid-window (see --seller-moves), so the warehouse can show
  SCD Type 2 history. Olist itself has no seller history; this is clearly a simulation.

Needs only the Python standard library. Writes data/landing/ and data/landing/window.json.
"""
import argparse
import csv
import hashlib
import json
import shutil
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
REFERENCE = ["customers", "sellers", "products", "geolocation", "category_translation"]


def read(src: Path, name: str):
    with open(src / FILES[name], newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        return header, list(reader)


def write(path: Path, header, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def landing_day(day: str, start: str, end: str) -> str | None:
    if day > end:
        return None
    return max(day, start)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("source", help="folder with the 9 Olist CSV files")
    ap.add_argument("--out", default="data/landing")
    ap.add_argument("--end", default="2018-08-31")
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--seller-moves", type=float, default=0.03, help="share of sellers that move (0 to disable)")
    args = ap.parse_args()

    src, out = Path(args.source), Path(args.out)
    end = args.end
    start = (date.fromisoformat(end) - timedelta(days=args.days - 1)).isoformat()
    shutil.rmtree(out, ignore_errors=True)

    # Orders decide which day their items and payments arrive.
    o_header, orders = read(src, "orders")
    ts = o_header.index("order_purchase_timestamp")
    order_day, by_day = {}, defaultdict(list)
    for row in orders:
        day = landing_day(row[ts][:10], start, end)
        if day:
            order_day[row[0]] = day
            by_day[day].append(row)
    for day, rows in by_day.items():
        write(out / "daily" / day / "orders.csv", o_header, rows)

    for name in ("order_items", "payments"):
        header, rows = read(src, name)
        grouped = defaultdict(list)
        for row in rows:
            if row[0] in order_day:
                grouped[order_day[row[0]]].append(row)
        for day, day_rows in grouped.items():
            write(out / "daily" / day / f"{name}.csv", header, day_rows)

    r_header, reviews = read(src, "reviews")
    created = r_header.index("review_creation_date")
    grouped = defaultdict(list)
    for row in reviews:
        if row[1] not in order_day:
            continue
        day = landing_day(max(row[created][:10], order_day[row[1]]), start, end)
        if day:
            grouped[day].append(row)
    for day, day_rows in grouped.items():
        write(out / "daily" / day / "reviews.csv", r_header, day_rows)

    for name in REFERENCE:
        header, rows = read(src, name)
        write(out / "reference" / f"{name}.csv", header, rows)

    # Simulated seller moves (SCD Type 2 demo): a deterministic sample of sellers changes city mid-window.
    s_header, sellers = read(src, "sellers")
    moves = []
    if args.seller_moves > 0 and len(sellers) > 1:
        move_day = (date.fromisoformat(start) + timedelta(days=args.days // 2)).isoformat()
        for i, row in enumerate(sellers):
            bucket = int(hashlib.md5(row[0].encode()).hexdigest(), 16) % 10_000
            if bucket < args.seller_moves * 10_000:
                target = sellers[(i + 1) % len(sellers)]
                moved = row[:]
                moved[1:4] = target[1:4]  # zip prefix, city, state of another real seller
                if moved != row:
                    moves.append(moved)
        if moves:
            write(out / "changes" / move_day / "sellers.csv", s_header, moves)

    (out / "window.json").write_text(json.dumps({"start": start, "end": end}, indent=2))
    days_with_orders = sorted(by_day)
    print(f"Window {start} to {end}: {len(order_day)} orders across {len(days_with_orders)} days "
          f"(first day includes all earlier history: {len(by_day.get(start, []))} orders).")
    print(f"Simulated seller moves: {len(moves)}")


if __name__ == "__main__":
    main()
