"""
check_intervals.py: see which data interval Airflow computes for any timetable and date,
without creating DAG runs.

Run it inside an Airflow container (Airflow must be importable):

    docker compose exec -T airflow-worker python - < scripts/check_intervals.py

Edit TIMETABLES and REFERENCE_TIMES below and run again.

Two questions it answers for each timetable:
  1. MANUAL runs:    "if I trigger at <time>, which window does the run get?"
                     -> timetable.infer_manual_data_interval(run_after=<time>)
                        = the LATEST window that has already ENDED before <time>
                          (you can only process data that's complete)
                        (UI/API pass your logical date here; the CLI passes the trigger time)
  2. SCHEDULED runs: "starting from start_date=<time>, which runs are created, and when do they fire?"
                     windows start at/after <time>, but each run fires only when its window ENDS,
                     so from the run's point of view its window is also in the past.
                     -> timetable.next_dagrun_info(...), what the scheduler and backfill use
"""
from datetime import timedelta

import pendulum
from airflow.timetables.base import TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable, DeltaDataIntervalTimetable
from airflow.timetables.trigger import CronTriggerTimetable

UTC = "UTC"

# ---- What to inspect -------------------------------------------------------
TIMETABLES = {
    # name shown in output              : timetable object (same objects you put in schedule=)
    '"@daily" (Airflow 3 default)':     CronTriggerTimetable("0 0 * * *", timezone=UTC),
    "CronTrigger daily, interval=1d":   CronTriggerTimetable("0 0 * * *", timezone=UTC, interval=timedelta(days=1)),
    "CronDataInterval daily":           CronDataIntervalTimetable("0 0 * * *", timezone=UTC),
    "CronDataInterval every 6h":        CronDataIntervalTimetable("0 */6 * * *", timezone=UTC),
    "CronDataInterval weekdays 09:30":  CronDataIntervalTimetable("30 9 * * 1-5", timezone=UTC),
    "DeltaDataInterval 90 minutes":     DeltaDataIntervalTimetable(timedelta(minutes=90)),
}

REFERENCE_TIMES = [
    "2026-12-10T00:00:00",   # exactly on a boundary
    "2026-12-10T08:17:00",   # mid-window
    "2026-12-12T11:00:00",   # a Saturday (see the weekdays timetable)
]

NEXT_RUNS = 4               # how many scheduled runs to list after the first reference time
DAG_START = "2026-12-01T00:00:00"
# ---------------------------------------------------------------------------


def fmt(dt):
    return dt.strftime("%a %m-%d %H:%M") if dt else "None"


def window(interval):
    length = timedelta(seconds=(interval.end - interval.start).total_seconds())
    return f"[{fmt(interval.start)} -> {fmt(interval.end)})  length={length}"


for name, tt in TIMETABLES.items():
    print("=" * 100)
    print(f"{name}    ({type(tt).__name__}, summary={tt.summary!r})")
    print("=" * 100)

    print("  MANUAL run triggered/dated at ...  -> inferred data interval")
    for ref in REFERENCE_TIMES:
        t = pendulum.parse(ref, tz=UTC)
        print(f"    {fmt(t):<16} -> {window(tt.infer_manual_data_interval(run_after=t))}")

    print(f"\n  SCHEDULED: first {NEXT_RUNS} runs of a DAG with start_date={REFERENCE_TIMES[0]}"
          "  (each fires at run_after = END of its window)")
    print(f"    {'logical_date':<16} {'run_after (fires at)':<22} data interval")
    restriction = TimeRestriction(earliest=pendulum.parse(DAG_START, tz=UTC), latest=None, catchup=True)
    # First run: a DAG whose start_date is the first reference time (what a backfill
    # or the scheduler would create first); then chain each run from the previous one.
    seed_end = pendulum.parse(REFERENCE_TIMES[0], tz=UTC)
    info = tt.next_dagrun_info(last_automated_data_interval=None, restriction=TimeRestriction(
        earliest=seed_end, latest=None, catchup=True))
    for _ in range(NEXT_RUNS):
        if info is None:
            break
        print(f"    {fmt(info.logical_date):<16} {fmt(info.run_after):<22} {window(info.data_interval)}")
        info = tt.next_dagrun_info(last_automated_data_interval=info.data_interval, restriction=restriction)
    print()
