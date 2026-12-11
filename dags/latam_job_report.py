"""Daily LatAm tech job pipeline, scheduled with Airflow.

One run per day of postings (the run's logical date, which is the start of its data
interval: the run for Dec 7 covers Dec 7 and starts once Dec 7 is over). Tasks, in order:

  extract -> volume_gate -> load -> transform -> quality_gate -> week_complete -> publish_report

- extract and load can hit passing problems (network, a locked file), so they retry with
  exponential backoff.
- volume_gate and quality_gate check the data. A failure there means the data is wrong, so
  they fail at once without retrying, and nothing after them runs. The bad day stays visible
  as a failed run until it is fixed and cleared.
- publish_report runs only for Sundays, when a Monday-to-Sunday week is complete.
- One run at a time (max_active_runs=1): the DuckDB file has one writer, and transform
  rebuilds every table from all raw rows.

Backfill (keep one run at a time):
  airflow backfill create --dag-id latam_job_report --from-date 2026-09-14 --to-date 2026-12-06 --max-active-runs 1
Real postings from a Get on Board snapshot:
  airflow backfill create --dag-id latam_job_report --from-date 2026-09-14 --to-date 2026-12-10 --max-active-runs 1 \\
    --dag-run-conf '{"snapshot": "snapshots/getonbrd-2026-12-11.jsonl", "allow_empty_days": true, "min_average_to_compare": 20}'
"""
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airflow.sdk import CronDataIntervalTimetable, Param, dag, get_current_context, task  # noqa: E402
from airflow.sdk.exceptions import AirflowFailException  # noqa: E402

from jobreport import gates, pipeline, report  # noqa: E402

DATA_DIR = os.environ.get("JOBREPORT_DATA")  # None means the default ./data next to the code
SITE_DIR = os.environ.get("JOBREPORT_SITE", str(Path(__file__).resolve().parent.parent / "site"))
RETRY_DELAY = timedelta(seconds=int(os.environ.get("JOBREPORT_RETRY_DELAY_SECONDS", "300")))


def _day():
    """The day of postings this run is for: the run's logical date. For a scheduled or
    backfill run that is the start of its data interval (the run for Dec 7 starts on Dec 8)."""
    return get_current_context()["logical_date"].date()


@dag(
    dag_id="latam_job_report",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 9, 14, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": RETRY_DELAY,
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": timedelta(hours=1),
        "execution_timeout": timedelta(minutes=30),
    },
    params={
        "input": Param(None, type=["null", "string"],
                       description="Path of a JSON Lines file to load for this day instead of the sample source."),
        "snapshot": Param(None, type=["null", "string"],
                          description="Path of a Get on Board snapshot (python -m jobreport fetch-getonbrd): "
                                      "the day gets the real postings published that day."),
        "allow_empty_days": Param(False, type="boolean",
                                  description="Let a day without postings pass both gates (a small real source)."),
        "min_average_to_compare": Param(0, type="integer", minimum=0,
                                        description="Skip the volume ratio when the weekday average is below this."),
    },
    tags=["etl", "duckdb"],
    doc_md=__doc__,
)
def latam_job_report():
    @task
    def extract():
        day = _day()
        # Fault injection for the tests: fail the first N tries, as a flaky job board would.
        fail_first = int(os.environ.get("JOBREPORT_FAIL_FIRST_TRIES", "0"))
        try_number = get_current_context()["ti"].try_number
        if try_number <= fail_first:
            raise ConnectionError(f"source not reachable (simulated, try {try_number} of the first {fail_first})")
        params = get_current_context()["params"]
        if params.get("snapshot"):
            source, input_path = "getonbrd", params["snapshot"]
        else:
            input_path = params.get("input")
            source = "file" if input_path else "sample"
        path, rows = pipeline.extract(day, source, input_path, DATA_DIR)
        return {"day": day.isoformat(), "source": source, "rows": rows}

    @task(retries=0)
    def volume_gate(landed):
        day = _day()
        params = get_current_context()["params"]
        try:
            gates.volume_gate(day, landed["rows"], DATA_DIR, allow_empty=params.get("allow_empty_days", False),
                              min_average=params.get("min_average_to_compare", 0))
        except gates.GateFailed as err:
            raise AirflowFailException(f"volume gate: {err}") from err
        return landed

    @task
    def load(landed):
        return pipeline.load(_day(), landed["source"], DATA_DIR)

    @task
    def transform(_loaded):
        return pipeline.transform(DATA_DIR)

    @task(retries=0)
    def quality_gate(_counts):
        allow_empty = get_current_context()["params"].get("allow_empty_days", False)
        try:
            return gates.quality_gate(_day(), DATA_DIR, allow_empty=allow_empty)
        except gates.GateFailed as err:
            raise AirflowFailException(f"quality gate: {err}") from err

    @task.short_circuit
    def week_complete(_checks):
        return _day().weekday() == 6  # Sunday

    @task
    def publish_report():
        weeks = report.build(SITE_DIR, DATA_DIR)
        return [w.isoformat() for w in weeks]

    landed = extract()
    week_complete(quality_gate(transform(load(volume_gate(landed))))) >> publish_report()


latam_job_report()
