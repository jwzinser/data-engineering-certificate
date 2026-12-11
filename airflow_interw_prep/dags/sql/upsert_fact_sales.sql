-- Jinja-templated: {{ ds }} is the run's logical date (YYYY-MM-DD).
-- ON CONFLICT makes re-runs idempotent: running the same day twice gives the same result.
INSERT INTO analytics.fact_sales
    (order_id, store_id, sale_date, product, category, quantity, unit_price, revenue)
SELECT order_id, store_id, sale_date, product, category, quantity, unit_price, revenue
FROM staging.sales_clean
WHERE sale_date = '{{ ds }}'
ON CONFLICT (order_id) DO UPDATE SET
    quantity   = EXCLUDED.quantity,
    unit_price = EXCLUDED.unit_price,
    revenue    = EXCLUDED.revenue,
    loaded_at  = now();
