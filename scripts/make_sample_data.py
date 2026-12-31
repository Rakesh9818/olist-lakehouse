"""Generate a small SYNTHETIC dataset in the exact Olist CSV format, for tests and CI.

It is made-up data, not real orders. It deliberately includes the quirks of the real dataset:
duplicate review_ids shared by different orders, many geolocation rows per zip code, canceled orders
without delivery dates, plus one order "delivered before it was purchased" to test quarantine.

  python scripts/make_sample_data.py --out tests/sample_olist
"""
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

STATES = [("sao paulo", "SP", "01310"), ("rio de janeiro", "RJ", "20040"), ("belo horizonte", "MG", "30110"),
          ("curitiba", "PR", "80010"), ("porto alegre", "RS", "90010")]
CATEGORIES = [("beleza_saude", "health_beauty"), ("informatica_acessorios", "computers_accessories"),
              ("moveis_decoracao", "furniture_decor"), ("esporte_lazer", "sports_leisure")]
FMT = "%Y-%m-%d %H:%M:%S"


def write(path: Path, header: list[str], rows: list[list]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="tests/sample_olist")
    ap.add_argument("--orders", type=int, default=200)
    ap.add_argument("--start", default="2018-01-01")
    ap.add_argument("--days", type=int, default=10)
    args = ap.parse_args()
    rng = random.Random(42)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    start = datetime.fromisoformat(args.start)

    sellers = [[f"seller{i:03d}", *[STATES[i % 5][2], STATES[i % 5][0], STATES[i % 5][1]]] for i in range(12)]
    write(out / "olist_sellers_dataset.csv", ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
          sellers)
    products = []
    for i in range(30):
        cat = CATEGORIES[i % 4][0] if i != 29 else ""  # one product with no category, like the real data
        products.append([f"product{i:03d}", cat, rng.randint(20, 60), rng.randint(100, 2000), rng.randint(1, 5),
                         rng.randint(100, 5000), rng.randint(10, 60), rng.randint(5, 40), rng.randint(10, 40)])
    write(out / "olist_products_dataset.csv",
          ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
           "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
          products)
    write(out / "product_category_name_translation.csv", ["product_category_name", "product_category_name_english"],
          [list(c) for c in CATEGORIES])
    geo = []
    for city, state, zip5 in STATES:
        for _ in range(4):  # several rows per zip, like the real geolocation file
            geo.append([zip5, round(-23.5 + rng.random(), 6), round(-46.6 + rng.random(), 6), city, state])
    write(out / "olist_geolocation_dataset.csv", ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
                                                 "geolocation_city", "geolocation_state"], geo)

    customers, orders, items, payments, reviews = [], [], [], [], []
    for i in range(args.orders):
        cust = f"cust{i:04d}"
        city, state, zip5 = STATES[i % 5]
        customers.append([cust, f"person{i % 150:04d}", zip5, city, state])
        offset = timedelta(days=rng.randint(0, args.days + 4), minutes=rng.randint(0, 1439))
        purchase = start - timedelta(days=5) + offset
        status = "canceled" if i % 25 == 0 else "delivered"
        approved = purchase + timedelta(hours=rng.randint(1, 20))
        carrier = approved + timedelta(days=rng.randint(1, 3)) if status == "delivered" else None
        delivered = carrier + timedelta(days=rng.randint(2, 15)) if carrier else None
        estimated = purchase + timedelta(days=12)
        if i == 7:
            delivered = purchase - timedelta(days=2)  # bad record: delivered before purchase
        oid = f"order{i:04d}"
        orders.append([oid, cust, status, purchase.strftime(FMT), approved.strftime(FMT),
                       carrier.strftime(FMT) if carrier else "", delivered.strftime(FMT) if delivered else "",
                       estimated.strftime("%Y-%m-%d 00:00:00")])
        total = 0.0
        for n in range(1, rng.choice([1, 1, 1, 2, 3]) + 1):
            price, freight = round(rng.uniform(10, 300), 2), round(rng.uniform(5, 40), 2)
            total += price + freight
            items.append([oid, n, f"product{rng.randint(0, 29):03d}", f"seller{rng.randint(0, 11):03d}",
                          (purchase + timedelta(days=3)).strftime(FMT), price, freight])
        if i % 20 == 3:
            payments.append([oid, 1, "credit_card", 3, round(total * 0.6, 2)])
            payments.append([oid, 2, "voucher", 1, round(total - round(total * 0.6, 2), 2)])
        else:
            payments.append([oid, 1, rng.choice(["credit_card", "boleto", "debit_card"]), rng.randint(1, 6),
                             round(total, 2)])
        if status == "delivered":
            created = (delivered or purchase) + timedelta(days=1)
            rid = "review_shared01" if i in (11, 12) else f"review{i:04d}"  # same review_id on two orders
            comment = "Chegou rapido,\nrecomendo!" if i % 9 == 0 else ""  # multi-line comment, like the real data
            reviews.append([rid, oid, rng.choice([5, 5, 4, 3, 1]), "", comment,
                            created.strftime("%Y-%m-%d 00:00:00"), (created + timedelta(days=1)).strftime(FMT)])

    write(out / "olist_customers_dataset.csv", ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                                               "customer_city", "customer_state"], customers)
    write(out / "olist_orders_dataset.csv", ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                                            "order_approved_at", "order_delivered_carrier_date",
                                            "order_delivered_customer_date", "order_estimated_delivery_date"], orders)
    write(out / "olist_order_items_dataset.csv", ["order_id", "order_item_id", "product_id", "seller_id",
                                                 "shipping_limit_date", "price", "freight_value"], items)
    write(out / "olist_order_payments_dataset.csv", ["order_id", "payment_sequential", "payment_type",
                                                    "payment_installments", "payment_value"], payments)
    write(out / "olist_order_reviews_dataset.csv", ["review_id", "order_id", "review_score", "review_comment_title",
                                                   "review_comment_message", "review_creation_date",
                                                   "review_answer_timestamp"], reviews)
    print(f"wrote synthetic Olist-format data to {out}: {len(orders)} orders, {len(items)} items")


if __name__ == "__main__":
    main()
