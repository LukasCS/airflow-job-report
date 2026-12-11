"""Gates the Airflow DAG runs before and after loading a day.

volume_gate   before loading: is the landed file's row count plausible for that weekday?
quality_gate  after transforming: do the data-quality checks in pipeline.CHECKS pass?

A gate that fails means the data is wrong, so retrying will not help: the DAG turns
these failures into AirflowFailException, which fails the task without retrying.
"""
from datetime import timedelta

from . import pipeline


class GateFailed(Exception):
    pass


def landed_rows(day, source="sample", data_dir=None):
    path = pipeline.raw_file(day, source, data_dir)
    with open(path, encoding="utf-8") as fh:
        return sum(1 for line in fh if line.strip())


def volume_gate(day, rows, data_dir=None, low=0.5, high=3.0, weeks=4):
    """Compares rows with the average for the same weekday over the previous weeks already loaded.
    Returns a sentence saying what was compared; raises GateFailed when rows is outside low..high
    times that average. Days with no history to compare with pass, and say so."""
    if rows == 0:
        raise GateFailed(f"{day}: the landed file is empty")
    earlier = [day - timedelta(days=7 * i) for i in range(1, weeks + 1)]
    con = pipeline.connect(data_dir)
    try:
        counts = [r[0] for r in con.execute(
            "SELECT count(*) FROM raw.postings WHERE run_date IN ({}) GROUP BY run_date".format(
                ",".join("?" * len(earlier))), earlier).fetchall()]
    finally:
        con.close()
    if not counts:
        return f"{day}: {rows} rows; no earlier {day:%A} loaded yet, nothing to compare with"
    avg = sum(counts) / len(counts)
    ratio = rows / avg
    msg = f"{day}: {rows} rows, {ratio:.2f} times the average of the last {len(counts)} {day:%A}s ({avg:.1f})"
    if ratio < low or ratio > high:
        raise GateFailed(msg + f"; allowed {low} to {high}")
    return msg


def quality_gate(day, data_dir=None):
    """Runs pipeline.check for the day. Returns the number of checks; raises GateFailed listing failures."""
    try:
        return pipeline.check(data_dir, min_rows_for=day)
    except pipeline.QualityError as err:
        raise GateFailed(str(err)) from err
