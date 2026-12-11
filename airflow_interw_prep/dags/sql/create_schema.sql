-- Idempotent DDL: safe to run on every DAG run.
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Landing table: holds only the current run's cleaned rows.
CREATE TABLE IF NOT EXISTS staging.sales_clean (
    order_id    TEXT,
    store_id    TEXT,
    sale_date   DATE,
    product     TEXT,
    category    TEXT,
    quantity    INTEGER,
    unit_price  NUMERIC(10, 2),
    revenue     NUMERIC(12, 2)
);

-- Fact table: one row per order, upserted by order_id.
CREATE TABLE IF NOT EXISTS analytics.fact_sales (
    order_id    TEXT PRIMARY KEY,
    store_id    TEXT        NOT NULL,
    sale_date   DATE        NOT NULL,
    product     TEXT        NOT NULL,
    category    TEXT        NOT NULL,
    quantity    INTEGER     NOT NULL,
    unit_price  NUMERIC(10, 2) NOT NULL,
    revenue     NUMERIC(12, 2) NOT NULL,
    loaded_at   TIMESTAMPTZ DEFAULT now()
);

-- Aggregate table consumed by the downstream "report" DAG.
CREATE TABLE IF NOT EXISTS analytics.daily_sales_summary (
    sale_date     DATE,
    store_id      TEXT,
    orders        INTEGER,
    units         INTEGER,
    revenue       NUMERIC(14, 2),
    avg_ticket    NUMERIC(12, 2),
    top_category  TEXT,
    PRIMARY KEY (sale_date, store_id)
);
