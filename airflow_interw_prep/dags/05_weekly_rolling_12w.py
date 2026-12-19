"""
05_weekly_rolling_12w: a weekly SQL report over the LAST 12 FULL WEEKS, written idempotently.

Every Monday 00:00 UTC the DAG rebuilds a 12-week snapshot:

    run fires Mon 2026-12-14 00:00
    data_interval = [Mon 12-07 00:00, Mon 12-14 00:00)          <- the week that just ended
    report window = [Mon 09-21 00:00, Mon 12-14 00:00)          <- 12 full weeks ending there

Tasks:
  seed_source_events   creates and fills a demo source table (hourly sales events), idempotently
  build_12w_snapshot   DELETE this snapshot + INSERT 12 weekly rows, in ONE transaction
  check_12_full_weeks  fails the run unless the snapshot has exactly 12 consecutive full weeks

Date rules that make it idempotent (the point of this file):
  1. Every date comes from the RUN (data_interval_end), never from now()/CURRENT_DATE.
     A rerun next month computes the exact same window as the original run.
  2. The window is anchored on data_interval_end, which the timetable always puts on a
     Monday 00:00 boundary (scheduled, backfill AND manual runs of an interval timetable),
     so the 12 weeks are always FULL weeks, never a partial current week.
  3. Half-open range: ts >= start AND ts < end. No double counting at the boundary.
  4. The target table is keyed by (report_week_end, week_start). A run owns the rows of
     its report_week_end and replaces them: DELETE + INSERT in one transaction.
     Running it once or ten times leaves the same 12 rows.
  5. Weeks are computed in UTC, the same timezone as the timetable.
  6. Concurrency: max_active_runs=1 is IGNORED by backfills (a backfill has its own
     --max-active-runs, default 10). Two runs doing CREATE TABLE IF NOT EXISTS at the same
     moment race in Postgres (UniqueViolation; found the hard way). So the DDL tasks set
     max_active_tis_per_dag=1: one instance at a time across ALL runs, backfills included.

Try it:
  airflow backfill create --dag-id weekly_rolling_12w --from-date 2026-11-30 --to-date 2026-12-07 \
      --max-active-runs 1          # optional: the DAG is also safe without it
  # then clear a run and rerun it: row counts and values stay identical
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.sdk import DAG, CronDataIntervalTimetable

CONN = "warehouse_db"

# ---- CONCEPT: Jinja variables shared by the SQL below.
# data_interval_end is a timezone-aware datetime (Monday 00:00 UTC for this timetable).
# `| ds` formats a datetime as YYYY-MM-DD.
WINDOW = """
{%- set report_end   = data_interval_end -%}
{%- set report_start = data_interval_end - macros.timedelta(weeks=12) -%}
"""

with DAG(
    dag_id="weekly_rolling_12w",
    start_date=datetime(2026, 9, 1),
    # CONCEPT: interval timetable -> each run covers [last Monday, this Monday)
    # and fires at the END of that week. "0 0 * * 1" = Monday 00:00.
    schedule=CronDataIntervalTimetable("0 0 * * 1", timezone="UTC"),
    catchup=False,
    max_active_runs=1,             # snapshots for different weeks never run concurrently
    tags=["learning", "dates", "idempotency", "sql"],
    doc_md=__doc__,
) as dag:

    # Demo source: one row per hour with a deterministic amount, so reruns read the same data.
    # Idempotent too: CREATE ... IF NOT EXISTS + INSERT ... ON CONFLICT DO NOTHING.
    seed_source_events = SQLExecuteQueryOperator(
        task_id="seed_source_events",
        conn_id=CONN,
        sql="""
            CREATE SCHEMA IF NOT EXISTS analytics;
            CREATE TABLE IF NOT EXISTS public.sales_events (
                event_ts TIMESTAMPTZ PRIMARY KEY,
                amount   NUMERIC(10, 2) NOT NULL
            );
            INSERT INTO public.sales_events (event_ts, amount)
            SELECT ts, round((10 + extract(hour FROM ts) + extract(dow FROM ts) * 3)::numeric, 2)
            FROM generate_series(timestamptz '2026-06-01 00:00+00',
                                 timestamptz '2027-03-01 00:00+00',
                                 interval '1 hour') AS g(ts)
            ON CONFLICT (event_ts) DO NOTHING;
        """,
        split_statements=True,
        max_active_tis_per_dag=1,      # CONCEPT: task-level concurrency across runs
    )

    # ---- CONCEPT: idempotent snapshot = DELETE the run's rows + INSERT them again,
    # in ONE transaction. SQLExecuteQueryOperator runs all statements on one connection
    # and commits once at the end (autocommit=False), so a failure halfway rolls back
    # everything: readers never see an empty or half-written snapshot.
    build_12w_snapshot = SQLExecuteQueryOperator(
        task_id="build_12w_snapshot",
        conn_id=CONN,
        sql=WINDOW + """
            CREATE TABLE IF NOT EXISTS analytics.weekly_sales_12w (
                report_week_end DATE        NOT NULL,   -- snapshot id = run's data_interval_end
                week_start      DATE        NOT NULL,   -- Monday the week starts (inclusive)
                week_end        DATE        NOT NULL,   -- next Monday (exclusive)
                events          INTEGER     NOT NULL,
                revenue         NUMERIC(14, 2) NOT NULL,
                built_by_run    TEXT        NOT NULL,
                built_at        TIMESTAMPTZ NOT NULL DEFAULT now(),   -- audit only, not used in logic
                PRIMARY KEY (report_week_end, week_start)
            );

            -- 1) remove whatever an earlier attempt/run wrote for THIS snapshot
            DELETE FROM analytics.weekly_sales_12w
            WHERE report_week_end = DATE '{{ report_end | ds }}';

            -- 2) rebuild it from the fixed window [report_start, report_end)
            INSERT INTO analytics.weekly_sales_12w
                (report_week_end, week_start, week_end, events, revenue, built_by_run)
            SELECT
                DATE '{{ report_end | ds }}',
                w.week_start::date,
                (w.week_start + interval '1 week')::date,
                count(e.event_ts),
                coalesce(sum(e.amount), 0),
                '{{ run_id }}'
            -- the 12 week starts, generated from the window (so weeks with no events still appear)
            FROM generate_series(timestamptz '{{ report_start }}',
                                 timestamptz '{{ report_end }}' - interval '1 week',
                                 interval '1 week') AS w(week_start)
            LEFT JOIN public.sales_events e
                   ON e.event_ts >= w.week_start                       -- half-open week
                  AND e.event_ts <  w.week_start + interval '1 week'
            GROUP BY w.week_start;
        """,
        split_statements=True,
        max_active_tis_per_dag=1,      # DDL + delete/insert: one run at a time, even in backfills
        show_return_value_in_logs=True,
    )

    # ---- CONCEPT: SQLCheckOperator fails the task if any value in the first row is falsy.
    check_12_full_weeks = SQLCheckOperator(
        task_id="check_12_full_weeks",
        conn_id=CONN,
        sql=WINDOW + """
            SELECT
                count(*) = 12                                                   AS has_12_weeks,
                min(week_start) = DATE '{{ report_start | ds }}'                AS starts_12_weeks_back,
                max(week_end)   = DATE '{{ report_end | ds }}'                  AS ends_at_interval_end,
                bool_and(extract(isodow FROM week_start) = 1)                   AS all_start_on_monday,
                bool_and(events = 7 * 24)                                       AS all_weeks_full
            FROM analytics.weekly_sales_12w
            WHERE report_week_end = DATE '{{ report_end | ds }}'
        """,
    )

    seed_source_events >> build_12w_snapshot >> check_12_full_weeks
