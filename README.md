# Airflow Job Report

The LatAm Tech Job Report pipeline scheduled with [Apache Airflow](https://airflow.apache.org/) 3:
one run per day, retries for passing failures, backfill of past days, and data-quality gates that stop
a bad day before it reaches the report.

The pipeline code in `jobreport/`, `sql/` and `seeds/` is the same as in the LatAm Tech Job Report
project; this project adds the DAG (`dags/latam_job_report.py`) and the gates (`jobreport/gates.py`).

The job postings are **synthetic**: the job boards could not be reached when this was built, so
`jobreport/sample.py` makes up postings in the raw format a job board would give. Nothing here describes
the real job market. A real file can be loaded for a day by triggering a run with `{"input": "/path/file.jsonl"}`.

## The DAG

```
extract -> volume_gate -> load -> transform -> quality_gate -> week_complete -> publish_report
```

| Task | What it does | On failure |
|---|---|---|
| extract | Writes the day's postings to `data/raw/<source>/<day>.jsonl` (sample, or the file given in the run's `input` param) | Retries 3 times, exponential backoff from 5 minutes |
| volume_gate | Compares the day's row count with the average of the same weekday over the last 4 weeks loaded; allows 0.5 to 3 times | Fails at once, no retry; nothing is loaded |
| load | Replaces that day's rows in `raw.postings` in one transaction | Retries |
| transform | Rebuilds staging, core and mart tables from all raw rows | Retries |
| quality_gate | Runs the 10 data-quality rules plus "the day has rows" | Fails at once, no retry; no report |
| week_complete | Lets the report run only for Sundays, when a Monday-to-Sunday week is complete | Skips the report on other days |
| publish_report | Writes the weekly HTML pages to `site/` | Retries |

Retries are for problems that can go away (a source that does not answer, a locked file). A failed gate
means the data is wrong, so retrying would only repeat the failure; the run fails, the day shows as failed,
and it can be cleared and run again once the data is fixed.

- Schedule: daily at 00:00 UTC, with data intervals. The run for a day starts once that day is over, and its
  logical date is the day it covers.
- `max_active_runs=1`: the DuckDB file has one writer, and transform reads every day loaded so far.
- `catchup=False`: past days are filled in on purpose, with a backfill.

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt               # apache-airflow 3.4.0, duckdb 2.0.1
export AIRFLOW_HOME=$PWD/airflow-home AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow dags reserialize
airflow dags unpause latam_job_report
airflow backfill create --dag-id latam_job_report --from-date 2026-09-14 --to-date 2026-12-06 --max-active-runs 1

airflow api-server --port 8080 &              # tasks report to it; also the UI
airflow scheduler &
airflow dag-processor &

airflow dags test latam_job_report 2026-12-07  # one day in a single process, no scheduler needed
```

Create the backfill before starting the scheduler and the DAG processor. With SQLite, `backfill create` running
while they write to the same file failed with `sqlite3.OperationalError: database is locked` on a laptop on
2026-12-11 (the 84-day backfill; an earlier failed run of `tools/check.sh` was most likely the same, its logs were
not kept). Both scripts now create the backfill first.

Keep `--max-active-runs 1` on backfills: a backfill runs up to 10 days at once by default, and the days
would then wait on each other for the DuckDB file.

`tools/check.sh` does all of this on a throwaway Airflow home and checks the results (below). Environment
variables it uses: `JOBREPORT_DATA` and `JOBREPORT_SITE` (where the warehouse and pages go),
`JOBREPORT_RETRY_DELAY_SECONDS` (first retry delay, 300 by default), and `JOBREPORT_FAIL_FIRST_TRIES`
(makes extract fail its first N tries, to test retries).

## Measured

On the machine it was built on (4 cores, Python 3.13, Airflow 3.4.0 with the LocalExecutor and SQLite):

| | |
|---|---|
| Backfill of 84 days (2026-09-14 to 2026-12-06) through the scheduler | 84 of 84 runs succeeded; 588 task instances (7 per day), 0 retries |
| Time for the last 77 of those days | 610 s, about 7.9 s per day (`tools/check.sh` was running at the same time for part of it) |
| Reports published | 12 (the 12 Sundays); skipped on the other 72 days |
| Tables after the backfill | Identical to running the pipeline directly on the same days: 5,571 raw rows, 5,213 postings, 74 rejected, 284 reposts, 17,770 skill links, 0 differing rows in every core and mart table |
| Unit tests | 10, all passing |
| `tools/check.sh` | 8 checks passing (about 3 minutes, most of it the 14-day backfill: 102 s) |

What `tools/check.sh` checks, with Airflow running for real:

1. The unit tests pass (DAG shape, retry settings, both gates).
2. The DAG parses with no import errors.
3. A source that fails twice: extract succeeds on try 3 and the run succeeds.
4. A source that never answers: extract gives up after 4 tries and load does not run.
5. A posting dated after its load day: the quality gate fails on its only try and the report does not run.
6. A Monday with 1 posting after Mondays with about 60: the volume gate fails and nothing is loaded.
7. A 14-day backfill through the scheduler: 14 of 14 runs succeed.
8. The tables it built equal a direct run of the same 14 days, and 2 weekly pages were published.

### Run again on a laptop (2026-12-11)

`python tools/see_it_run.py` runs `tools/check.sh` and then `tools/full_backfill.sh` (the whole 84-day backfill,
from scratch, timed) in Docker (`python:3.13-slim`, Airflow 3.4.0, SQLite, limited to 4 CPUs), and opens the
Airflow UI in Chrome (5 of 5, with nothing else running on the laptop):

| | |
|---|---|
| Backfill of 84 days through the scheduler | 84 of 84 runs succeeded in 631 s, 7.5 s per day; 588 task instances, 0 retries |
| Reports published | 12, skipped on the other 72 days; 12 week pages |
| Tables after the backfill | 5,571 raw rows, 5,213 postings, 74 rejected, 284 reposts, 17,770 skill links; 0 differing rows in all 4 core and 4 mart tables against a direct run |
| `tools/check.sh` | 8 checks passing, 195 s (the 14-day backfill: 105 s) |

Running it here found the `database is locked` failure described under "Run it": the 84-day backfill failed when
it was created after the scheduler had started. Both scripts now create it first.

![The DAG in the Airflow UI after the 84-day backfill](docs/airflow-dag.png)

## License

MIT
