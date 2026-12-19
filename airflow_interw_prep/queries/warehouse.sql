-- =============================================================================
-- WAREHOUSE DB queries (database: warehouse): the data the pipeline produced.
--   docker compose exec -T postgres psql -U airflow -d warehouse -f - < queries/warehouse.sql
-- =============================================================================

\echo '=== Tables created by setup.create_schema'
\dt staging.*
\dt analytics.*

\echo '=== Rows per day in the fact table (should be stable across re-runs = idempotent)'
SELECT sale_date, count(*) AS rows, count(DISTINCT order_id) AS unique_orders,
       sum(revenue) AS revenue, max(loaded_at) AS last_loaded
FROM analytics.fact_sales
GROUP BY sale_date
ORDER BY sale_date;

\echo '=== Daily summary (output of load.build_daily_summary)'
SELECT * FROM analytics.daily_sales_summary ORDER BY sale_date DESC, revenue DESC;

\echo '=== Sample of fact rows'
SELECT order_id, store_id, sale_date, product, category, quantity, unit_price, revenue
FROM analytics.fact_sales
ORDER BY loaded_at DESC
LIMIT 10;

\echo '=== Revenue by category, last 7 days'
SELECT category, sum(quantity) AS units, sum(revenue) AS revenue
FROM analytics.fact_sales
WHERE sale_date > current_date - 7
GROUP BY category
ORDER BY revenue DESC;

\echo '=== Results of 01_basics_operators'
SELECT * FROM public.basics_results ORDER BY created_at DESC LIMIT 5;

\echo '=== Results saved by 00_lala.py (flavor_classic): one row per run, upserted'
SELECT run_id, run_after, result, saved_at, times_saved
FROM public.lala_results
ORDER BY run_after DESC;
