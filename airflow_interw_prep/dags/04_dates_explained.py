"""
04_dates_explained: what every date in a DAG run means.

Three DAGs with the SAME tasks and DIFFERENT timetables, so you can compare:

  dates_trigger   schedule="@daily"                    -> Airflow 3 default: trigger semantics
                                                          (data interval has zero length)
  dates_interval  CronDataIntervalTimetable(daily)     -> interval semantics (Airflow 2 style):
                                                          run covers [day, next day)
  dates_6h_window CronDataIntervalTimetable("0 */6 * * *") -> interval semantics, 6-hour windows:
                                                          [00-06), [06-12), [12-18), [18-24)

Each run has 4 tasks:
  show_dates_python  prints every date from the task context (Python)
  slow_step          sleeps 20s, so start/end times are visibly different
  show_dates_jinja   prints the same dates through Jinja templates (Bash)
  rows_in_window     SQL: counts hourly events inside [data_interval_start, data_interval_end)
                     -> 24 for a daily window, 6 for a 6h window, 0 for a trigger (zero-length) window

Try:
  airflow dags trigger dates_trigger                                   # manual, no logical date
  airflow dags trigger dates_trigger --logical-date 2026-12-10T00:00:00+00:00
  airflow backfill create --dag-id dates_interval --from-date 2026-12-10 --to-date 2026-12-10
  airflow backfill create --dag-id dates_6h_window --from-date 2026-12-10 --to-date 2026-12-10
Then compare the logs, and query dag_run / task_instance (see README "Dates").

CONCEPT: logical_date / ds = which slice of DATA a run is about.
         start_date / end_date = when the run or task actually EXECUTED (wall clock).
"""
import time
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, task

DATE_KEYS = [
    # key in the context              what it means
    ("logical_date",                  "the run's data date (None for manual runs without --logical-date)"),
    ("ds",                            "logical_date as YYYY-MM-DD"),
    ("ds_nodash",                     "logical_date as YYYYMMDD (handy for file names)"),
    ("ts",                            "logical_date as full ISO timestamp"),
    ("data_interval_start",           "start of the data window this run covers"),
    ("data_interval_end",             "end of the data window"),
    ("prev_data_interval_start_success", "data_interval_start of the previous successful run"),
]


def build(dag_id: str, schedule):
    with DAG(
        dag_id=dag_id,
        start_date=datetime(2026, 12, 1),
        schedule=schedule,
        catchup=False,
        tags=["learning", "dates"],
        doc_md=__doc__,
    ) as dag:

        @task
        def show_dates_python(**context):
            dr = context["dag_run"]
            ti = context["ti"]
            rows = [(k, context.get(k), why) for k, why in DATE_KEYS]
            rows += [
                ("dag_run.run_id",     dr.run_id,     "name of the run: <run_type>__<run_after>"),
                ("dag_run.run_type",   dr.run_type,   "scheduled / manual / backfill / asset_triggered"),
                ("dag_run.run_after",  dr.run_after,  "earliest moment the run was allowed to start"),
                ("dag_run.start_date", dr.start_date, "WALL CLOCK: when the run actually started"),
                ("ti.start_date",      ti.start_date, "WALL CLOCK: when THIS task started"),
                ("now (inside task)",  datetime.now().astimezone(), "the real time right now"),
                ("dag_run.end_date",   "-- not known yet --", "set when the LAST task finishes; query dag_run after"),
            ]
            print("\n" + "=" * 110)
            print(f"{'field':<34} {'value':<34} meaning")
            print("-" * 110)
            for k, v, why in rows:
                print(f"{k:<34} {str(v):<34} {why}")
            print("=" * 110)
            return {k: str(context.get(k)) for k, _ in DATE_KEYS}

        @task
        def slow_step():
            time.sleep(20)      # makes task/run start and end times clearly different

        show_dates_jinja = BashOperator(
            task_id="show_dates_jinja",
            # Jinja renders these at run time. In a manual run WITHOUT a logical
            # date, ds / ds_nodash / data_interval_* are UNDEFINED in Airflow 3 and
            # `{{ data_interval_start }}` alone fails the task with UndefinedError
            # (found the hard way). `| default(...)` makes the template safe.
            bash_command="""
            echo "ds                  = {{ ds | default('UNDEFINED (no logical date)') }}"
            echo "ds_nodash           = {{ ds_nodash | default('UNDEFINED') }}"
            echo "yesterday_ds        = {{ macros.ds_add(ds, -1) if ds is defined and ds else 'UNDEFINED' }}"
            echo "data_interval_start = {{ data_interval_start | default('UNDEFINED') }}"
            echo "data_interval_end   = {{ data_interval_end | default('UNDEFINED') }}"
            echo "run_id              = {{ run_id }}"
            echo "run_after           = {{ dag_run.run_after }}"
            echo "run start_date      = {{ dag_run.start_date }}"
            echo "this task started   = {{ ti.start_date }}"
            """,
        )

        # ---- CONCEPT: incremental load over the run's data window.
        # The standard pattern is a half-open interval: >= start AND < end, so
        # consecutive runs never overlap and never leave gaps. generate_series
        # fakes an "events" table with one row per hour.
        # The {% set %} fallback keeps manual runs without a logical date from
        # failing (their data_interval_* are undefined).
        rows_in_window = SQLExecuteQueryOperator(
            task_id="rows_in_window",
            conn_id="warehouse_db",
            sql="""
            {% set s = data_interval_start | default(dag_run.run_after) %}
            {% set e = data_interval_end | default(dag_run.run_after) %}
            SELECT
                '{{ s }}'::timestamptz                          AS window_start,
                '{{ e }}'::timestamptz                          AS window_end,
                '{{ e }}'::timestamptz - '{{ s }}'::timestamptz AS window_length,
                count(ts)                                       AS events_in_window,
                min(ts)                                         AS first_event,
                max(ts)                                         AS last_event
            FROM generate_series(timestamptz '2026-11-01', timestamptz '2027-01-31',
                                 interval '1 hour') AS events(ts)
            WHERE ts >= '{{ s }}' AND ts < '{{ e }}'      -- half-open window
            """,
            show_return_value_in_logs=True,              # print the result row in the task log
        )

        show_dates_python() >> slow_step() >> show_dates_jinja >> rows_in_window
    return dag


# Airflow 3 default for cron strings: trigger semantics (no data interval).
build("dates_trigger", schedule="@daily")

# Interval semantics: each run covers [midnight, next midnight) and fires at the END.
build("dates_interval", schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"))

# Same idea, 4 windows per day: each run covers 6 hours and fires at the END of it.
build("dates_6h_window", schedule=CronDataIntervalTimetable("0 */6 * * *", timezone="UTC"))
