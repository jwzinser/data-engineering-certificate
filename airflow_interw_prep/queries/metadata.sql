-- =============================================================================
-- Airflow METADATA DB queries (database: airflow), tested on Airflow 3.4.0
--   docker compose exec -T postgres psql -U airflow -d airflow -f - < queries/metadata.sql
--
-- READ-ONLY. Never UPDATE/DELETE these tables by hand: use the UI, CLI or REST API.
-- The schema is internal and changes between versions (see notes below).
--
-- 3.4 SCHEMA NOTES
--   * task_instance keeps ONE ROW PER ATTEMPT (tries and clears).
--       working_set = true   -> the current attempt (what the UI shows)
--       working_set IS NULL  -> an archived attempt (archived_reason = 'retry')
--   * XComs live in xcom_v2, linked by task_instance_id (not dag_id/run_id).
--   * Mapped tasks: rendered_map_index holds the label ('NYC', 'LA', ...).
--   * Rendered templates live in rtif_v2.rendered_fields (JSON).
-- =============================================================================

\echo '=== 1. Latest DAG runs'
SELECT dag_id, run_id, run_type, state,
       logical_date::date             AS logical_date,
       end_date - start_date          AS duration,
       conf
FROM dag_run
ORDER BY start_date DESC NULLS LAST
LIMIT 10;

\echo '=== 2. Current state of every task in the latest retail_sales_pipeline run'
SELECT ti.task_id,
       ti.rendered_map_index           AS map_label,
       ti.state,
       ti.try_number,
       round(ti.duration::numeric, 2)  AS secs,
       ti.operator,
       ti.hostname                     AS worker
FROM task_instance ti
WHERE ti.working_set
  AND ti.dag_id = 'retail_sales_pipeline'
  AND ti.run_id = (SELECT run_id FROM dag_run
                   WHERE dag_id = 'retail_sales_pipeline'
                   ORDER BY start_date DESC LIMIT 1)
ORDER BY ti.start_date NULLS LAST;

\echo '=== 3. Attempt history: every failed try, including retried ones'
SELECT dag_id, task_id, run_id, try_number, state,
       coalesce(archived_reason, 'current') AS attempt
FROM task_instance
WHERE state IN ('failed', 'upstream_failed', 'up_for_retry')
ORDER BY start_date DESC NULLS LAST
LIMIT 20;

\echo '=== 4. Run summary: task counts by state, per run'
SELECT dr.dag_id, dr.run_id, dr.state AS run_state,
       count(*) FILTER (WHERE ti.state = 'success') AS success,
       count(*) FILTER (WHERE ti.state = 'skipped') AS skipped,
       count(*) FILTER (WHERE ti.state IN ('failed', 'upstream_failed')) AS failed
FROM dag_run dr
JOIN task_instance ti ON ti.dag_id = dr.dag_id AND ti.run_id = dr.run_id AND ti.working_set
GROUP BY dr.dag_id, dr.run_id, dr.state, dr.start_date
ORDER BY dr.start_date DESC
LIMIT 10;

\echo '=== 5. XComs (task results) of the latest retail_sales_pipeline run'
SELECT ti.task_id, ti.rendered_map_index AS map_label, x.key,
       left(x.value::text, 100) AS value
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set
  AND ti.dag_id = 'retail_sales_pipeline'
  AND ti.run_id = (SELECT run_id FROM dag_run
                   WHERE dag_id = 'retail_sales_pipeline'
                   ORDER BY start_date DESC LIMIT 1)
ORDER BY x.timestamp;

\echo '=== 6. Pipeline metrics extracted from the transform_sales XCom (JSONB)'
SELECT ti.run_id,
       (x.value ->> 'clean_rows')::int   AS clean_rows,
       x.value -> 'dropped'              AS dropped,
       (x.value ->> 'revenue')::numeric  AS revenue
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set
  AND ti.task_id = 'transform_sales'
  AND x.key = 'return_value'
ORDER BY x.timestamp DESC;

\echo '=== 7. Which way did the branch go? (skipmixin_key XCom)'
SELECT ti.run_id, x.value -> 'followed' AS followed
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set AND ti.task_id = 'has_rows_to_load' AND x.key = 'skipmixin_key';

\echo '=== 8. Rendered templates: the SQL that actually ran'
SELECT ti.run_id, ti.task_id, r.rendered_fields ->> 'sql' AS rendered_sql
FROM rtif_v2 r
JOIN task_instance ti ON ti.id = r.task_instance_id
WHERE ti.working_set AND ti.task_id = 'quality.rows_loaded_today'
ORDER BY ti.start_date DESC
LIMIT 3;

\echo '=== 9. Asset lineage: producer task -> event -> consumer run'
SELECT a.uri, e.source_dag_id, e.source_task_id, e.source_run_id,
       dr.dag_id AS triggered_dag, dr.run_id AS triggered_run
FROM asset_event e
JOIN asset a                    ON a.id = e.asset_id
LEFT JOIN dagrun_asset_event de ON de.event_id = e.id
LEFT JOIN dag_run dr            ON dr.id = de.dag_run_id
ORDER BY e.timestamp DESC
LIMIT 10;

\echo '=== 10. Task duration stats (successful attempts)'
SELECT task_id, count(*) AS runs,
       round(avg(duration)::numeric, 2) AS avg_s,
       round(max(duration)::numeric, 2) AS max_s
FROM task_instance
WHERE dag_id = 'retail_sales_pipeline' AND state = 'success'
GROUP BY task_id
ORDER BY avg_s DESC;

\echo '=== 11. DAGs: paused?, schedule, next run, last parse'
SELECT dag_id, is_paused, timetable_summary, next_dagrun, last_parsed_time
FROM dag
ORDER BY dag_id;

\echo '=== 12. DAG import errors (empty = good)'
SELECT filename, left(stacktrace, 200) AS error FROM import_error;

\echo '=== 13. Audit log: who did what (triggers, clears, state changes, CLI)'
SELECT dttm, event, dag_id, task_id, owner
FROM log
ORDER BY dttm DESC
LIMIT 15;
