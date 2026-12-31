# Olist E-commerce Lakehouse

A daily **medallion lakehouse** (Bronze → Silver → Gold) for ~100K real marketplace orders from the public
**Olist** dataset. **PySpark** ingests and cleans the data, **dbt** builds a **Kimball star schema** with
**SCD Type 2** seller history and **incremental** facts, **Airflow** runs it day by day, and every run is
**tested and reconciled** before Gold tables are exported for **Power BI**. **CI** runs the whole pipeline on
every push.

> Which sellers deliver late? Which states wait longest? Where does revenue come from? This lakehouse
> answers those from clean, tested, history-aware tables.

## Results

Real Olist data, 30-day window (Aug 2 – Aug 31, 2018), with all earlier history loaded on day one.
All 30 daily Airflow runs succeeded.

| Metric | Value |
|---|---|
| Orders in the warehouse | 99,421 (93,522 history + 5,899 during the window) |
| Order items / payments / reviews | 112,649 / 103,866 / 99,205 |
| Customers / sellers / products | 99,441 / 3,095 / 32,951 |
| Orders quarantined in Silver | 0 (no order failed validation) |
| Geolocation rows collapsed | 1,000,163 rows → 19,015 zip codes |
| Reconciliation | every day: orders landed = orders in `fct_orders` |
| Seller versions (SCD Type 2) | 3,179 versions for 3,095 sellers (84 sellers moved, simulated) |
| dbt tests per run | 29 (28 pass + 1 warning), about 1.3 s |
| Orders where payments ≠ items + freight (warning test) | 235 |
| Average run time per day | about 2–3 minutes |

## Architecture

```
 Olist CSVs (Kaggle)
      │  scripts/prepare_landing.py: daily drops, like a source system delivering files
      ▼
 data/landing/daily/YYYY-MM-DD/*.csv   (+ reference tables on day one, seller changes mid-window)
      │
 ┌────┴───────────── Airflow DAG: olist_lakehouse_daily (one run per day, backfilled) ─────────────┐
 │ bronze_ingest → silver_transform → dbt_snapshot → dbt_run → dbt_test → reconcile → export_gold │
 └─────────────────────────────────────────────────────────────────────────────────────────────────┘
      │
      ▼
 Bronze  (PySpark → Parquet)  raw text, as delivered, partitioned by ingest day, with load metadata
 Silver  (PySpark → Parquet)  typed, deduplicated, validated; bad orders → _quarantine_orders with a reason
 Gold    (dbt → DuckDB)       star schema, SCD2 history, marts  →  exported to Parquet for Power BI
```

### Gold data model

| Table | Grain | Notes |
|---|---|---|
| `fct_orders` | one order | delivery days, late flag, order value, payments. Incremental by day |
| `fct_order_items` | one item | linked to the seller **version valid at purchase time** |
| `fct_reviews` | one review | reviews arrive after delivery, so they have their own fact and ingest day |
| `dim_customer` | customer | with latitude/longitude from the collapsed geolocation table |
| `dim_product` | product | categories translated to English |
| `dim_seller` | seller version | **SCD Type 2**: `valid_from`, `valid_to`, `is_current` |
| `dim_date` | day | |
| `mart_seller_performance` | seller | revenue, late-delivery rate, average review score |
| `mart_daily_sales` | day × state × category | orders, items, revenue |
| `mart_delivery_by_state` | customer state | average delivery days and late rate |

## Design decisions

- **Medallion layers.** Bronze keeps everything as delivered (all text, nothing lost), so Silver can always be
  rebuilt. Silver does typing, deduplication and validation. Gold models the business.
- **Quarantine instead of delete.** Orders that fail validation (for example, delivered before purchase) move
  to `_quarantine_orders` with a reason. Their items, payments and reviews are held back too, so nothing in
  Gold points at a rejected order.
- **Idempotent, incremental runs.** Bronze overwrites only its own day's partition; facts use dbt
  `delete+insert` on the ingest day. Retries and backfills give the same result.
- **SCD Type 2 with point-in-time joins.** A dbt snapshot keeps every version of each seller. Order items join
  to the version valid when the order was placed, so a seller moving city doesn't rewrite history.
- **Reconciliation.** After dbt, the DAG checks: orders landed that day minus orders quarantined equals rows
  in `fct_orders` for that day. A mismatch fails the run before anything is exported.
- **Real-data quirks handled.** Olist reuses some `review_id`s across orders (key is review + order), the
  geolocation file has many rows per zip code (collapsed to one point), product columns are misspelled
  (`lenght`), some products have no category, and review comments contain line breaks.
- **Time zone safe.** Olist timestamps are local times, stored as timezone-free timestamps so dates never shift.

**One simulation, clearly labeled:** Olist has no seller history, so `prepare_landing.py` makes a small,
deterministic share of sellers "move" to another real seller's city halfway through the window
(`--seller-moves 0` turns it off). That's what demonstrates SCD Type 2.

## Data tests (every run)

`unique` and `not_null` on every key · `relationships` from every fact to its dimensions (including the SCD2
seller version) · `accepted_values` for order status and review scores · custom tests: exactly one current
version per seller, no delivery before purchase · **warning** test: payments that don't add up to items + freight.

## Run it

Needs **Docker Desktop**. Spark, dbt and Airflow all run inside Docker.

### 1. Get the data

Download the **Brazilian E-Commerce Public Dataset by Olist** from Kaggle
(https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Unzip the 9 CSV files into `data/olist/`.
The data is not committed to this repo.

### 2. Create the daily landing files

```bash
python scripts/prepare_landing.py data/olist --end 2018-08-31 --days 30
```

Orders before the window arrive on the first day as the initial history load. More days means a longer backfill
(about a minute per day).

### 3. Start Airflow

```bash
docker compose up -d --build
```

The first build takes several minutes (Java, Spark and dbt). Then open **http://localhost:8080** and log in with
`admin` / `admin`.

### 4. Run the pipeline

Turn on **olist_lakehouse_daily**. Airflow backfills every day in the window, one run at a time.

### 5. Explore the results

- **Power BI:** Get Data → **Parquet** → open the files in `data/lake/gold/`.
- **SQL:** open `data/lake/warehouse.duckdb` with DuckDB or DBeaver (close it before the next run, since
  DuckDB allows one writer at a time).

## Tests and CI

```bash
pytest -q
```

GitHub Actions installs Java, Spark and dbt, then runs lint, unit tests and the **full pipeline** on a small
**synthetic** dataset in the Olist format (`scripts/make_sample_data.py`). It includes a bad order, shared
review ids and a seller move, so quarantine, deduplication and SCD Type 2 are tested on every push.

## Stack

Apache Airflow 2.10 · PySpark 3.5 · dbt (DuckDB) · DuckDB · Parquet · Docker Compose · GitHub Actions · Power BI

## Insights

From `mart_delivery_by_state` (delivered orders only):

- **Alagoas (AL) has the worst delivery experience:** 21.4% of orders arrive late, and customers wait 24.5 days on average.
- **The Northeast lags behind:** Alagoas, Maranhão (17.4% late), Sergipe (15.2%), Piauí (13.9%) and Ceará (13.8%) have the five highest late-delivery rates.
- **Volume doesn't guarantee speed:** Rio de Janeiro (RJ), the second-largest market with 12,353 delivered orders, still has 12.1% of orders arriving late.
- **Roraima (RR) has the longest average wait (29.3 days),** but with only 41 orders, that number is less reliable.