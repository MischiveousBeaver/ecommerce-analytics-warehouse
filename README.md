# E-commerce Analytics Warehouse: Olist Brazilian Marketplace

[![CI](https://github.com/MischiveousBeaver/ecommerce-analytics-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/MischiveousBeaver/ecommerce-analytics-warehouse/actions/workflows/ci.yml)

# Project Overview

An end-to-end analytics warehouse built on Olist's public Brazilian e-commerce dataset (about 100,000 orders from September 2016 to October 2018). The static dataset is replayed one business day at a time, so the pipeline loads it incrementally like a production feed: orders arrive with only a purchase time and gain approval, carrier and delivery updates on later days. Airflow orchestrates the daily load into PostgreSQL, and dbt models it into a star schema and ten business marts that answer questions from six stakeholders. This project focuses on analytics engineering and SQL, built on the same production habits as a data engineering pipeline: validation, quarantine, auditing, idempotent reruns, tests and CI.

**Key findings** ([full memo](analysis/insights.md)): deliveries 4+ days late turn 68 to 79% of reviews negative; only 3.0% of customers ever order twice; 17.5% of sellers make 80% of GMV; Northeast customers get late orders twice as often as the Southeast.

# Table of contents

---

- [Core Technologies](#core-technologies)
- [Architecture](#architecture)
- [Business Questions](#business-questions)
- [Data Sources and Data Dictionary](#data-sources-and-data-dictionary)
- [Schema Explanation](#schema-explanation)
- [Data Quality](#data-quality)
- [Running The Pipeline](#running-the-pipeline)
- [Project Structure](#project-structure)
- [Design Decisions](#design-decisions)
- [Testing and Results](#testing-and-results)
- [Known Limitations](#known-limitations)

# Core Technologies

---

**Data Ingestion:** Python (pandas), kagglehub

**Database Definition, Querying, and Transformation:** SQL

**Data Storage and Management:** PostgreSQL

**Data Transformation and Modeling:** dbt (dbt-postgres)

**Task Orchestration:** Apache Airflow

**Containerisation:** Docker and Docker Compose

**Testing and CI:** pytest, dbt tests, ruff, GitHub Actions

**Business Intelligence:** Power BI

# Architecture

---

![Architecture](docs/Architecture.drawio.png)

- **Replay simulator** (`src/simulator/replay.py`): writes one folder of landing files per business day, holding only what Olist knew that day.
- **PostgreSQL (operational layer):** the Python ingestion loads each day into `raw`, validates it into `staging` or `quarantine`, and records every load in `audit`.
- **dbt (analytics layer):** builds the `stg` views, the `warehouse` star schema and the `marts` in the same PostgreSQL database.

Data Flow Diagrams:

- [Context Diagram](docs/DFDs/Context_Diagram.drawio.png)
- [Level 1 Diagram](docs/DFDs/Level_1_Diagram.drawio.png)
- [Level 2 Diagram](docs/DFDs/Level_2_Diagram.drawio.png)

**Batch Pipeline**

The `olist_daily` DAG loads the next business day on every run (a simulated clock), and `olist_backfill` loads a whole range in one run.

| Ordinal Number | Task | Description |
| -------------- | ---- | ----------- |
| 1 | `plan_day` | Picks the day after the oldest table watermark; skips the run once the history is fully loaded |
| 2 | `start_run` | Opens a run record in `audit.pipeline_runs` |
| 3 | `replay` | Writes the day's landing files and a manifest with the row count of each file |
| 4 | `ingest` (x 9) | One mapped task per table: landing file → `raw` → validation → `staging` or `quarantine`, in one transaction |
| 5 | `dbt_build` | Rebuilds the warehouse and marts incrementally and runs all 152 dbt tests |
| 6 | `finish_success` / `finish_failed` | Closes the run record with its final status and row counts |

**What arrives on each business day**

| Ordinal Number | Table | Released on |
| -------------- | ----- | ----------- |
| 1 | orders | A new version on every day the order changes: purchase, approval, carrier hand-off, delivery (308,452 versions of 99,441 orders) |
| 2 | order_items, order_payments | The purchase date |
| 3 | order_reviews | The day the customer answered the survey |
| 4 | customers | The purchase date (Olist issues one customer_id per order) |
| 5 | sellers, products | The date of their first sale |
| 6 | geolocation, category_translation | The first day (reference data) |

# Business Questions

---

| Ordinal Number | Stakeholder | Question | Mart |
| -------------- | ----------- | -------- | ---- |
| 1 | Head of Growth | Do customers come back, and which ones are worth the most? | `mart_customer_cohorts`, `mart_customer_rfm`, `mart_customer_ltv` |
| 2 | Head of Operations | Where and why are deliveries late? | `mart_delivery_performance` |
| 3 | Head of Customer Experience | What drives 1 and 2-star reviews? | `mart_review_drivers` |
| 4 | Head of Marketplace | Which sellers carry the platform, and which hurt it? | `mart_seller_scorecard` |
| 5 | CFO | How are GMV, freight and payment behaviour trending? | `mart_sales_daily`, `mart_payment_behavior` |
| 6 | Head of Merchandising | Which categories grow, and what is bought together? | `mart_category_performance`, `mart_basket_pairs` |

The answers, with numbers and the queries behind them, are in [analysis/insights.md](analysis/insights.md). The Power BI dashboard is described in [dashboard/README.md](dashboard/README.md).

# Data Sources and Data Dictionary

---

Source:

**Brazilian E-Commerce Public Dataset by Olist = "https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce"** (licence CC BY-NC-SA 4.0)

The raw tables keep the values exactly as published (all text). The data types below are those of the staging tables.

Orders Table Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | order_id | Unique order identifier | CHAR(32) | None | `e481f51cbdc54678b7cc49136f2d6af7` |
| 2 | effective_date | Business date on which this version of the order became known | DATE | Date | `2017-10-02` |
| 3 | customer_id | Customer key for this order; each order gets its own | CHAR(32) | None | `9ef432eb6251297304e76186b10a928d` |
| 4 | order_status | Order status | TEXT | None | `delivered` |
| 5 | order_purchase_timestamp | Purchase time | TIMESTAMP | Local time | `2017-10-02 10:56:33` |
| 6 | order_approved_at | Payment approval time | TIMESTAMP | Local time | `2017-10-02 11:07:15` |
| 7 | order_delivered_carrier_date | Hand-off to the logistics partner | TIMESTAMP | Local time | `2017-10-04 19:55:00` |
| 8 | order_delivered_customer_date | Delivery to the customer | TIMESTAMP | Local time | `2017-10-10 21:25:13` |
| 9 | order_estimated_delivery_date | Delivery date promised at purchase | DATE | Date | `2017-10-18` |

Order Items Table Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | order_id | Order the item belongs to | CHAR(32) | None | `e481f51cbdc54678b7cc49136f2d6af7` |
| 2 | order_item_id | Item number within the order | SMALLINT | None | `1` |
| 3 | product_id | Product sold | CHAR(32) | None | `87285b34884572647811a353c7ac498a` |
| 4 | seller_id | Seller who sold it | CHAR(32) | None | `3504c0cb71d7fa48d967e0e4c94d59d9` |
| 5 | shipping_limit_date | Deadline for the seller to hand the item to the carrier | TIMESTAMP | Local time | `2017-10-06 11:07:15` |
| 6 | price | Item price | NUMERIC(12,2) | BRL | `29.99` |
| 7 | freight_value | Freight charged for the item | NUMERIC(12,2) | BRL | `8.72` |

Order Payments Table Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | order_id | Order paid | CHAR(32) | None | `e481f51cbdc54678b7cc49136f2d6af7` |
| 2 | payment_sequential | Payment number within the order (an order can combine methods) | SMALLINT | None | `1` |
| 3 | payment_type | Method: credit_card, boleto, voucher, debit_card, not_defined | TEXT | None | `credit_card` |
| 4 | payment_installments | Number of installments | SMALLINT | Installments | `1` |
| 5 | payment_value | Amount paid | NUMERIC(12,2) | BRL | `18.12` |

Order Reviews Table Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | review_id | Survey identifier; one survey can cover several orders | CHAR(32) | None | `a54f0611adc9ed256b57ede6b6eb5114` |
| 2 | order_id | Order reviewed | CHAR(32) | None | `e481f51cbdc54678b7cc49136f2d6af7` |
| 3 | review_score | Score from 1 to 5 | SMALLINT | Stars | `4` |
| 4 | review_comment_title | Optional title, in Portuguese (usually empty) | TEXT | None | `Recomendo` |
| 5 | review_comment_message | Optional comment, in Portuguese | TEXT | None | `Não testei o produto ainda` |
| 6 | review_creation_date | Date the survey was sent | TIMESTAMP | Local time | `2017-10-11 00:00:00` |
| 7 | review_answer_timestamp | Time the customer answered | TIMESTAMP | Local time | `2017-10-12 03:43:48` |

Customers, Sellers and Products Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | customer_unique_id | The real person behind one or more customer_ids | CHAR(32) | None | `7c396fd4830fd04220f754e42b4e5bff` |
| 2 | customer_zip_code_prefix | First 5 digits of the customer's zip code | CHAR(5) | None | `03149` |
| 3 | customer_state | State (UF) | CHAR(2) | None | `SP` |
| 4 | seller_zip_code_prefix | First 5 digits of the seller's zip code | CHAR(5) | None | `09350` |
| 5 | product_category_name | Category in Portuguese; empty for 610 products | TEXT | None | `utilidades_domesticas` |
| 6 | product_weight_g | Product weight | INTEGER | Grams | `500` |
| 7 | product_length_cm, product_height_cm, product_width_cm | Package dimensions | INTEGER | Centimetres | `19`, `8`, `13` |

Geolocation Table Data Dictionary

| Ordinal Number | Column Name | Meaning | Data Type | Unit | Example |
| -------------- | ----------- | ------- | --------- | ---- | ------- |
| 1 | geolocation_zip_code_prefix | Zip code prefix | CHAR(5) | None | `01037` |
| 2 | geolocation_lat | Latitude of one point in that prefix | DOUBLE PRECISION | Degrees | `-23.5456` |
| 3 | geolocation_lng | Longitude of one point in that prefix | DOUBLE PRECISION | Degrees | `-46.6393` |
| 4 | geolocation_city | City name (spellings vary) | TEXT | None | `sao paulo` |
| 5 | geolocation_state | State (UF) | CHAR(2) | None | `SP` |

# Schema Explanation

---

**Warehouse Entity Relationship Diagram**

![Warehouse Schema ERD](docs/Warehouse_Schema_ERD.png)

The warehouse is a Kimball star schema built by dbt:

- `fct_orders`: an accumulating snapshot, one row per order. It is incremental: each run recomputes only the orders that received a new version, item, payment or review since the last run, and replaces their rows.
- `fct_order_items`, `fct_payments`, `fct_reviews`: transaction facts at item, payment and review grain.
- `dim_customer`: a Slowly Changing Dimension Type 2 on the real customer (`customer_unique_id`). A new version starts when a customer orders from a different address (252 customers moved). Facts join the version that was valid at purchase time.
- `dim_seller`, `dim_product`, `dim_geolocation`, `dim_date`: Type 1 dimensions.

| Ordinal Number | Mart | Grain | SQL Technique |
| -------------- | ---- | ----- | ------------- |
| 1 | `mart_sales_daily` | Day × state × category group | `GROUPING SETS` for all subtotals in one pass |
| 2 | `mart_customer_cohorts` | Cohort month × months since first order | Cohort join, `generate_series` to fill empty months |
| 3 | `mart_customer_rfm` | Customer | `NTILE(5)` for recency and monetary scores |
| 4 | `mart_customer_ltv` | Customer | `LAG()` for the gap between orders |
| 5 | `mart_delivery_performance` | Month × seller state × customer state | `PERCENTILE_CONT` for median and 90th percentile |
| 6 | `mart_review_drivers` | Driver × bucket | Bucketing, `FILTER` aggregates, long format |
| 7 | `mart_seller_scorecard` | Seller × month | `RANK()`, running `SUM() OVER`, Pareto classes |
| 8 | `mart_category_performance` | Category × month | Densified grid, `LAG()` for MoM and YoY growth |
| 9 | `mart_basket_pairs` | Category pair | Self-join, support, confidence and lift |
| 10 | `mart_payment_behavior` | Payment type × installment band | Window shares of total |

**Operational Schema Entity Relationship Diagram**

![Operational Schema ERD](docs/Operational_Schema_ERD.png)

The DBML sources of both diagrams are in `docs/dbml/` (paste them into dbdiagram.io to edit).

# Data Quality

---

| Ordinal Number | Stage | Checks | Handling of Invalid Data |
| -------------- | ----- | ------ | ------------------------ |
| 1 | Replay simulator | Each day's manifest records the row count of every file | The ingestion refuses a file whose row count doesn't match |
| 2 | Python validation | Ids, statuses, payment types, dates, numbers, ranges, Brazilian states, zip codes, coordinates inside Brazil | Moved to `quarantine.rejected_records` with every reason |
| 3 | PostgreSQL constraints | Primary keys and CHECK constraints on staging; audit counts must add up | The load fails and rolls back |
| 4 | Audit | `records_extracted = records_loaded + records_rejected + records_skipped` for every file and run | Enforced by a constraint |
| 5 | dbt tests (152) | Keys, relationships, accepted values and ranges, SCD2 integrity, point-in-time joins, payment reconciliation, mart totals against facts | `dbt build` fails (the payment reconciliation warns below 1,000 mismatches) |

Anomalies in the source are kept and flagged rather than fixed: 1,359 orders handed to the carrier before approval, 303 orders whose payments don't match items plus freight, 827 review ids shared by several orders, and 42 geolocation points outside Brazil (the only rows quarantined).

# Running The Pipeline

---

**Prerequisites:** WSL2 (Ubuntu), Python 3.12, PostgreSQL 13 or later, Docker Desktop (for Airflow), a free Kaggle account for the download.

```bash
# 1. Set up the environment
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # fill in POSTGRES_* (POSTGRES_DB=olist)
set -a; source .env; set +a

# 2. Download the dataset into data/source
python scripts/download_data.py

# 3. Create the database and schemas
psql -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE olist;"
psql -h "$POSTGRES_HOST" -U "$POSTGRES_USER" -d olist -f SQL/database_and_schema.sql

# 4. Replay and load the whole history (about 3 minutes), or a range with --start / --end
python -m src.batch_pipeline.run_batch backfill

# 5. Build the warehouse and marts and run the tests
cd dbt && dbt build --profiles-dir . && cd ..

# 6. Start Airflow (http://localhost:8090), then unpause olist_daily
docker compose -f docker/compose-airflow.yml --project-directory . up -d --build
```

Other commands: `run_batch daily` loads the next business day, `run_batch status` shows the watermarks and recent runs, and `pytest` runs the test suite.

# Project Structure

---

```
ecommerce-analytics-warehouse/
├── README.md
├── requirements.txt
├── pyproject.toml
├── .env.example
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── docs.yml
├── SQL/
│   └── database_and_schema.sql
├── scripts/
│   ├── download_data.py
│   └── make_ci_sample.py
├── src/
│   ├── simulator/
│   │   └── replay.py
│   └── batch_pipeline/
│       ├── batch_components.py
│       └── run_batch.py
├── airflow/
│   └── dags/
│       ├── olist_daily.py
│       └── olist_backfill.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/
│   ├── seeds/
│   │   ├── brazil_states.csv
│   │   ├── category_groups.csv
│   │   └── category_translation_patch.csv
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   ├── warehouse/
│   │   ├── marts/
│   │   └── exposures.yml
│   ├── tests/
│   └── docs/
├── docker/
│   ├── airflow.Dockerfile
│   ├── compose-airflow.yml
│   └── requirements-airflow.txt
├── tests/
│   ├── test_replay.py
│   ├── test_validation.py
│   ├── test_ingestion.py
│   └── fixtures/olist_sample/
├── analysis/
│   └── insights.md
├── dashboard/
│   ├── README.md
│   └── olist_theme.json
└── docs/
    ├── Architecture.drawio.png
    ├── Warehouse_Schema_ERD.png
    ├── Operational_Schema_ERD.png
    ├── dbml/
    └── DFDs/
        ├── Context_Diagram.drawio.png
        ├── Level_1_Diagram.drawio.png
        └── Level_2_Diagram.drawio.png
```

# Design Decisions

---

- **Replaying the dataset instead of loading it once:** a one-off load of a finished snapshot hides every hard part of a real pipeline. The replay produces late-arriving updates, which the accumulating snapshot has to absorb, and day-by-day loads, which make the watermarks, idempotency and audit meaningful.
- **SCD Type 2 rebuilt from staging instead of dbt snapshots:** a dbt snapshot only records state when it runs, so a backfill that loads two years in one run would keep only the latest address. Staging keeps every order with its address, so the full history is rebuilt on each run, and version numbers stay stable so facts keep pointing at the right version.
- **PostgreSQL for the warehouse:** about 1.5 million rows fit comfortably in PostgreSQL, so the project runs locally and in CI at no cost. No Spark: at this size it would add overhead without benefit.
- **Every row accounted for:** each landing file is loaded in one transaction (raw, staging, quarantine, audit row and watermark together). A rerun replaces its raw partition and skips rows staging already has, so it never duplicates data.
- **Anomalies flagged, not dropped:** an order with out-of-order timestamps still happened and still earned revenue, so it stays in the facts with a flag; only rows that cannot be real (coordinates outside Brazil) are quarantined.

# Testing and Results

---

- Full history: 786 business days and 1,760,709 rows replayed and loaded in 2 minutes 43 seconds; `dbt build` runs 33 models, 3 seeds and 152 tests in 37 seconds (187 pass, 1 intended warning for the 303 payment mismatches).
- The incremental build was checked against a full rebuild: loading part of the history, building, loading more days and building again gives exactly the same facts (a dbt test compares them on every run).
- pytest: 49 tests (replay correctness, validation rules, and ingestion against a real PostgreSQL: idempotent reruns, watermark gaps, a full backfill of the sample). They pass on pandas 3 and on pandas 2.1, the version in the Airflow image.
- Both Airflow DAGs were run end to end with Airflow 3.3.
- CI on every push: ruff, pytest, then the whole pipeline and `dbt build` on a 1,300-order sample of real Olist data in `tests/fixtures/olist_sample/`.

# Known Limitations

---

- The daily feed is simulated from a finished snapshot, so the "late-arriving" updates follow the timestamps Olist recorded rather than a live system.
- The final status of a canceled or unavailable order appears on its last recorded milestone, because Olist does not record when the cancellation happened.
- The Airflow daily DAG advances one simulated day per run; history is loaded with the backfill DAG first.
- The Power BI dashboard is built by hand from `dashboard/README.md`, since a `.pbix` file can't be generated in code.
- The review figures in the memo come from the 100,000-row version of the reviews file; the current Kaggle file has 99,224 rows.
