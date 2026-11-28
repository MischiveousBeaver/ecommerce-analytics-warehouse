-- ==================================================
-- OLIST E-COMMERCE PIPELINE: PostgreSQL schemas (operational layer)
-- ==================================================
-- PostgreSQL holds the operational layers written by Python:
--   raw        -> landing files exactly as received (all text), one partition per business date
--   staging    -> typed, validated rows; orders keep every version (one per business date)
--   quarantine -> rows that failed validation, with the reason
--   audit      -> one row per pipeline run, one row per table load, and the load watermarks
--
-- dbt builds the analytics layers on top of staging, in their own schemas:
--   stg (views) -> warehouse (star schema) -> marts (business tables)
--
-- Works on PostgreSQL 13+ (tested on 16 and 18). Safe to run more than once.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS audit;

-- ==================================================
-- 1. AUDIT
-- ==================================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_name       TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'running',
    business_date_from  DATE,
    business_date_to    DATE,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ,
    records_extracted   BIGINT NOT NULL DEFAULT 0,
    records_loaded      BIGINT NOT NULL DEFAULT 0,
    records_rejected    BIGINT NOT NULL DEFAULT 0,
    records_skipped     BIGINT NOT NULL DEFAULT 0,
    error_message       TEXT,

    CONSTRAINT run_status_check CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    CONSTRAINT run_counts_add_up CHECK (records_extracted = records_loaded + records_rejected + records_skipped),
    CONSTRAINT run_time_check CHECK (finished_at IS NULL OR finished_at >= started_at)
);

-- One row per table per business date per run: the lineage of every landing file.
CREATE TABLE IF NOT EXISTS audit.table_loads (
    run_id              UUID NOT NULL REFERENCES audit.pipeline_runs(run_id),
    table_name          TEXT NOT NULL,
    business_date       DATE NOT NULL,
    source_file         TEXT,
    records_extracted   BIGINT NOT NULL,
    records_loaded      BIGINT NOT NULL,
    records_rejected    BIGINT NOT NULL,
    records_skipped     BIGINT NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (run_id, table_name, business_date),
    CONSTRAINT load_counts_non_negative CHECK (
        records_extracted >= 0 AND records_loaded >= 0 AND records_rejected >= 0 AND records_skipped >= 0),
    CONSTRAINT load_counts_add_up CHECK (records_extracted = records_loaded + records_rejected + records_skipped)
);

-- Last business date fully loaded per table. Moves only after a successful load.
CREATE TABLE IF NOT EXISTS audit.load_watermarks (
    table_name          TEXT PRIMARY KEY,
    last_business_date  DATE NOT NULL,
    last_run_id         UUID REFERENCES audit.pipeline_runs(run_id),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ==================================================
-- 2. QUARANTINE
-- ==================================================

CREATE TABLE IF NOT EXISTS quarantine.rejected_records (
    rejected_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          UUID REFERENCES audit.pipeline_runs(run_id),
    table_name      TEXT NOT NULL,
    business_date   DATE NOT NULL,
    record          JSONB NOT NULL,
    record_hash     CHAR(32) NOT NULL,
    error_message   TEXT NOT NULL,
    rejected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (table_name, record_hash)           -- a rerun never quarantines the same row twice
);

-- ==================================================
-- 3. RAW TABLES (all text, exactly as the landing files)
-- ==================================================
-- Every raw table carries the same lineage columns. A rerun of a business date replaces
-- that date's rows, so raw always matches the landing files one to one.

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id                        TEXT,
    customer_id                     TEXT,
    order_status                    TEXT,
    order_purchase_timestamp        TEXT,
    order_approved_at               TEXT,
    order_delivered_carrier_date    TEXT,
    order_delivered_customer_date   TEXT,
    order_estimated_delivery_date   TEXT,
    _business_date                  DATE NOT NULL,
    _source_file                    TEXT NOT NULL,
    _run_id                         UUID NOT NULL,
    _ingested_at                    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id            TEXT,
    order_item_id       TEXT,
    product_id          TEXT,
    seller_id           TEXT,
    shipping_limit_date TEXT,
    price               TEXT,
    freight_value       TEXT,
    _business_date      DATE NOT NULL,
    _source_file        TEXT NOT NULL,
    _run_id             UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id                TEXT,
    payment_sequential      TEXT,
    payment_type            TEXT,
    payment_installments    TEXT,
    payment_value           TEXT,
    _business_date          DATE NOT NULL,
    _source_file            TEXT NOT NULL,
    _run_id                 UUID NOT NULL,
    _ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.order_reviews (
    review_id               TEXT,
    order_id                TEXT,
    review_score            TEXT,
    review_comment_title    TEXT,
    review_comment_message  TEXT,
    review_creation_date    TEXT,
    review_answer_timestamp TEXT,
    _business_date          DATE NOT NULL,
    _source_file            TEXT NOT NULL,
    _run_id                 UUID NOT NULL,
    _ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id                 TEXT,
    customer_unique_id          TEXT,
    customer_zip_code_prefix    TEXT,
    customer_city               TEXT,
    customer_state              TEXT,
    _business_date              DATE NOT NULL,
    _source_file                TEXT NOT NULL,
    _run_id                     UUID NOT NULL,
    _ingested_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id               TEXT,
    seller_zip_code_prefix  TEXT,
    seller_city             TEXT,
    seller_state            TEXT,
    _business_date          DATE NOT NULL,
    _source_file            TEXT NOT NULL,
    _run_id                 UUID NOT NULL,
    _ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id                  TEXT,
    product_category_name       TEXT,
    product_name_lenght         TEXT,       -- Olist's own spelling, renamed in dbt staging
    product_description_lenght  TEXT,
    product_photos_qty          TEXT,
    product_weight_g            TEXT,
    product_length_cm           TEXT,
    product_height_cm           TEXT,
    product_width_cm            TEXT,
    _business_date              DATE NOT NULL,
    _source_file                TEXT NOT NULL,
    _run_id                     UUID NOT NULL,
    _ingested_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.geolocation (
    geolocation_zip_code_prefix TEXT,
    geolocation_lat             TEXT,
    geolocation_lng             TEXT,
    geolocation_city            TEXT,
    geolocation_state           TEXT,
    _business_date              DATE NOT NULL,
    _source_file                TEXT NOT NULL,
    _run_id                     UUID NOT NULL,
    _ingested_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.category_translation (
    product_category_name           TEXT,
    product_category_name_english   TEXT,
    _business_date                  DATE NOT NULL,
    _source_file                    TEXT NOT NULL,
    _run_id                         UUID NOT NULL,
    _ingested_at                    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS raw_orders_date ON raw.orders (_business_date);
CREATE INDEX IF NOT EXISTS raw_order_items_date ON raw.order_items (_business_date);
CREATE INDEX IF NOT EXISTS raw_order_payments_date ON raw.order_payments (_business_date);
CREATE INDEX IF NOT EXISTS raw_order_reviews_date ON raw.order_reviews (_business_date);
CREATE INDEX IF NOT EXISTS raw_customers_date ON raw.customers (_business_date);
CREATE INDEX IF NOT EXISTS raw_sellers_date ON raw.sellers (_business_date);
CREATE INDEX IF NOT EXISTS raw_products_date ON raw.products (_business_date);
CREATE INDEX IF NOT EXISTS raw_geolocation_date ON raw.geolocation (_business_date);
CREATE INDEX IF NOT EXISTS raw_category_translation_date ON raw.category_translation (_business_date);

-- ==================================================
-- 4. STAGING TABLES (typed and validated)
-- ==================================================
-- Olist timestamps are local Brazilian time without a zone, so they stay TIMESTAMP.
-- Pipeline timestamps (staged_at) are TIMESTAMPTZ.

-- Orders are a change log: one row per order per business date on which it changed.
-- dbt reads the latest version per order for the accumulating snapshot fact.
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id                        CHAR(32) NOT NULL,
    effective_date                  DATE NOT NULL,
    customer_id                     CHAR(32) NOT NULL,
    order_status                    TEXT NOT NULL,
    order_purchase_timestamp        TIMESTAMP NOT NULL,
    order_approved_at               TIMESTAMP,
    order_delivered_carrier_date    TIMESTAMP,
    order_delivered_customer_date   TIMESTAMP,
    order_estimated_delivery_date   DATE NOT NULL,
    run_id                          UUID NOT NULL,
    staged_at                       TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (order_id, effective_date),
    CONSTRAINT order_status_check CHECK (order_status IN
        ('created', 'approved', 'invoiced', 'processing', 'shipped', 'delivered', 'canceled', 'unavailable')),
    CONSTRAINT order_version_after_purchase CHECK (effective_date >= order_purchase_timestamp::date)
);

CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id            CHAR(32) NOT NULL,
    order_item_id       SMALLINT NOT NULL,
    product_id          CHAR(32) NOT NULL,
    seller_id           CHAR(32) NOT NULL,
    shipping_limit_date TIMESTAMP NOT NULL,
    price               NUMERIC(12, 2) NOT NULL,
    freight_value       NUMERIC(12, 2) NOT NULL,
    business_date       DATE NOT NULL,
    run_id              UUID NOT NULL,
    staged_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (order_id, order_item_id),
    CONSTRAINT item_number_check CHECK (order_item_id >= 1),
    CONSTRAINT item_price_check CHECK (price > 0),
    CONSTRAINT item_freight_check CHECK (freight_value >= 0)
);

CREATE TABLE IF NOT EXISTS staging.order_payments (
    order_id                CHAR(32) NOT NULL,
    payment_sequential      SMALLINT NOT NULL,
    payment_type            TEXT NOT NULL,
    payment_installments    SMALLINT NOT NULL,
    payment_value           NUMERIC(12, 2) NOT NULL,
    business_date           DATE NOT NULL,
    run_id                  UUID NOT NULL,
    staged_at               TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (order_id, payment_sequential),
    CONSTRAINT payment_sequential_check CHECK (payment_sequential >= 1),
    CONSTRAINT payment_type_check CHECK (payment_type IN ('credit_card', 'boleto', 'voucher', 'debit_card', 'not_defined')),
    CONSTRAINT payment_installments_check CHECK (payment_installments >= 0),
    CONSTRAINT payment_value_check CHECK (payment_value >= 0)
);

-- review_id alone is not unique in Olist: the same survey can cover several orders.
CREATE TABLE IF NOT EXISTS staging.order_reviews (
    review_id               CHAR(32) NOT NULL,
    order_id                CHAR(32) NOT NULL,
    review_score            SMALLINT NOT NULL,
    review_comment_title    TEXT,
    review_comment_message  TEXT,
    review_creation_date    TIMESTAMP NOT NULL,
    review_answer_timestamp TIMESTAMP NOT NULL,
    business_date           DATE NOT NULL,
    run_id                  UUID NOT NULL,
    staged_at               TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (review_id, order_id),
    CONSTRAINT review_score_check CHECK (review_score BETWEEN 1 AND 5),
    CONSTRAINT review_answer_check CHECK (review_answer_timestamp >= review_creation_date)
);

-- One row per customer_id. customer_id is per order; customer_unique_id is the person.
CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id                 CHAR(32) PRIMARY KEY,
    customer_unique_id          CHAR(32) NOT NULL,
    customer_zip_code_prefix    CHAR(5) NOT NULL,
    customer_city               TEXT NOT NULL,
    customer_state              CHAR(2) NOT NULL,
    business_date               DATE NOT NULL,
    run_id                      UUID NOT NULL,
    staged_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.sellers (
    seller_id               CHAR(32) PRIMARY KEY,
    seller_zip_code_prefix  CHAR(5) NOT NULL,
    seller_city             TEXT NOT NULL,
    seller_state            CHAR(2) NOT NULL,
    business_date           DATE NOT NULL,
    run_id                  UUID NOT NULL,
    staged_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.products (
    product_id                  CHAR(32) PRIMARY KEY,
    product_category_name       TEXT,
    product_name_lenght         INTEGER,
    product_description_lenght  INTEGER,
    product_photos_qty          INTEGER,
    product_weight_g            INTEGER,
    product_length_cm           INTEGER,
    product_height_cm           INTEGER,
    product_width_cm            INTEGER,
    business_date               DATE NOT NULL,
    run_id                      UUID NOT NULL,
    staged_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT product_measures_check CHECK (
        coalesce(product_weight_g, 0) >= 0 AND coalesce(product_length_cm, 0) >= 0
        AND coalesce(product_height_cm, 0) >= 0 AND coalesce(product_width_cm, 0) >= 0)
);

-- The source repeats the same point many times; geo_hash keeps one copy of each distinct row.
CREATE TABLE IF NOT EXISTS staging.geolocation (
    geo_hash                    CHAR(32) PRIMARY KEY,
    geolocation_zip_code_prefix CHAR(5) NOT NULL,
    geolocation_lat             DOUBLE PRECISION NOT NULL,
    geolocation_lng             DOUBLE PRECISION NOT NULL,
    geolocation_city            TEXT NOT NULL,
    geolocation_state           CHAR(2) NOT NULL,
    business_date               DATE NOT NULL,
    run_id                      UUID NOT NULL,
    staged_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT geolocation_in_brazil CHECK (
        geolocation_lat BETWEEN -34.0 AND 5.5 AND geolocation_lng BETWEEN -74.5 AND -34.5)
);

CREATE TABLE IF NOT EXISTS staging.category_translation (
    product_category_name           TEXT PRIMARY KEY,
    product_category_name_english   TEXT NOT NULL,
    business_date                   DATE NOT NULL,
    run_id                          UUID NOT NULL,
    staged_at                       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- dbt's incremental models filter on staged_at
CREATE INDEX IF NOT EXISTS staging_orders_staged_at ON staging.orders (staged_at);
CREATE INDEX IF NOT EXISTS staging_order_items_staged_at ON staging.order_items (staged_at);
CREATE INDEX IF NOT EXISTS staging_order_payments_staged_at ON staging.order_payments (staged_at);
CREATE INDEX IF NOT EXISTS staging_order_reviews_staged_at ON staging.order_reviews (staged_at);
CREATE INDEX IF NOT EXISTS staging_order_reviews_order ON staging.order_reviews (order_id);
CREATE INDEX IF NOT EXISTS staging_customers_unique ON staging.customers (customer_unique_id);
CREATE INDEX IF NOT EXISTS staging_geolocation_zip ON staging.geolocation (geolocation_zip_code_prefix);
