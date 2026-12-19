-- =============================================================================
-- test_queries.sql — every exploration query, for BOTH databases, in one file.
--
-- Run the whole file (it switches databases by itself with \c):
--   psql "postgresql://airflow:airflow@localhost:5433/airflow" -f queries/test_queries.sql
--   docker compose exec -T postgres psql -U airflow -d airflow -f - < queries/test_queries.sql
--
-- Or from inside psql (started in the airflow_interw_prep/ folder):
--   \i queries/test_queries.sql
--
-- Or copy/paste single queries. Remember which DB you're connected to:
--   Part 1 -> airflow DB, Part 2 -> warehouse DB.
--
-- Note: task_instance keeps one row per attempt in Airflow 3.4.
-- Keep "WHERE working_set" to see only the current attempt (what the UI shows).
-- =============================================================================

\pset pager off


-- #############################################################################
-- PART 1 — AIRFLOW METADATA DB  (runs, task states, XComs, lineage, audit)
-- #############################################################################
\c airflow

\echo '\n=== A1. DAGs: paused?, schedule, next run'
SELECT dag_id, is_paused, timetable_summary, next_dagrun
FROM dag
ORDER BY dag_id;

\echo '\n=== A2. Latest DAG runs'
SELECT dag_id, run_id, run_type, state, logical_date::date,
       end_date - start_date AS duration, conf
FROM dag_run
ORDER BY start_date DESC
LIMIT 10;

\echo '\n=== A3. Current state of each task in the latest pipeline run (UI Grid view)'
SELECT task_id, rendered_map_index AS store, state, try_number,
       round(duration::numeric, 2) AS secs, operator
FROM task_instance
WHERE working_set
  AND dag_id = 'retail_sales_pipeline'
  AND run_id = (SELECT run_id FROM dag_run WHERE dag_id = 'retail_sales_pipeline'
                ORDER BY start_date DESC LIMIT 1)
ORDER BY start_date NULLS LAST;

\echo '\n=== A4. Every failed attempt, including ones that later succeeded on retry'
SELECT dag_id, task_id, run_id, try_number, state,
       coalesce(archived_reason, 'current') AS attempt
FROM task_instance
WHERE state IN ('failed', 'upstream_failed')
ORDER BY start_date DESC
LIMIT 20;

\echo '\n=== A5. Task results (XComs) of the latest pipeline run'
SELECT ti.task_id, ti.rendered_map_index AS store, x.key,
       left(x.value::text, 100) AS value
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set
  AND ti.dag_id = 'retail_sales_pipeline'
  AND ti.run_id = (SELECT run_id FROM dag_run WHERE dag_id = 'retail_sales_pipeline'
                   ORDER BY start_date DESC LIMIT 1)
ORDER BY x.timestamp;

\echo '\n=== A6. Metrics from the transform_sales XCom, per run (JSON)'
SELECT ti.run_id,
       (x.value ->> 'clean_rows')::int  AS clean_rows,
       x.value -> 'dropped'             AS dropped,
       (x.value ->> 'revenue')::numeric AS revenue
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set
  AND ti.task_id = 'transform_sales'
  AND x.key = 'return_value';

\echo '\n=== A7. Which branch did each run take?'
SELECT ti.run_id, x.value -> 'followed' AS followed
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set
  AND ti.task_id = 'has_rows_to_load'
  AND x.key = 'skipmixin_key';

\echo '\n=== A8. The real SQL that ran, after {{ ds }} was rendered'
SELECT ti.run_id, r.rendered_fields ->> 'sql' AS sql
FROM rtif_v2 r
JOIN task_instance ti ON ti.id = r.task_instance_id
WHERE ti.working_set
  AND ti.task_id = 'quality.rows_loaded_today';

\echo '\n=== A9. Asset lineage: which pipeline run triggered which consumer run'
SELECT e.source_dag_id, e.source_run_id,
       dr.dag_id AS triggered_dag, dr.run_id AS triggered_run
FROM asset_event e
LEFT JOIN dagrun_asset_event de ON de.event_id = e.id
LEFT JOIN dag_run dr            ON dr.id = de.dag_run_id
ORDER BY e.timestamp DESC;

\echo '\n=== A10. Audit log: who triggered / cleared / ran what'
SELECT dttm, event, dag_id, task_id, owner
FROM log
ORDER BY dttm DESC
LIMIT 15;


-- #############################################################################
-- PART 2 — WAREHOUSE DB  (the data the pipeline produced)
-- #############################################################################
\c warehouse

\echo '\n=== W1. Tables created by the pipeline'
\dt staging.*
\dt analytics.*

\echo '\n=== W2. Rows per day (rows = unique_orders -> re-runs do not duplicate = idempotent)'
SELECT sale_date, count(*) AS rows, count(DISTINCT order_id) AS unique_orders,
       sum(revenue) AS revenue
FROM analytics.fact_sales
GROUP BY sale_date
ORDER BY sale_date;

\echo '\n=== W3. Daily summary (output of load.build_daily_summary)'
SELECT *
FROM analytics.daily_sales_summary
ORDER BY sale_date DESC, revenue DESC;

\echo '\n=== W4. Sample of cleaned fact rows'
SELECT order_id, store_id, sale_date, product, category, quantity, unit_price, revenue
FROM analytics.fact_sales
ORDER BY loaded_at DESC
LIMIT 10;

\echo '\n=== W5. Revenue by category'
SELECT category, sum(quantity) AS units, sum(revenue) AS revenue
FROM analytics.fact_sales
GROUP BY category
ORDER BY revenue DESC;

\echo '\n=== W6. Staging table (only the last loaded day)'
SELECT sale_date, count(*)
FROM staging.sales_clean
GROUP BY sale_date;

\echo '\n=== W7. Result of the 01_basics_operators DAG'
SELECT *
FROM public.basics_results
ORDER BY created_at DESC;

\echo '\n=== W8. Results saved by 00_lala.py (flavor_classic). times_saved > 1 = re-run, but still one row'
SELECT run_id, run_after, result, saved_at, times_saved
FROM public.lala_results
ORDER BY run_after DESC;
