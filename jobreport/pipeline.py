"""The pipeline steps. Each step can run on its own, which is how a scheduler
(see the Airflow and dbt versions of this project) calls them:

  extract(day)   writes the day's raw postings to data/raw/<source>/<day>.jsonl
  load(day)      copies that file into raw.postings in DuckDB (replacing that day)
  transform()    rebuilds the staging, core and mart tables from all raw rows
  check()        runs the data-quality checks; raises QualityError on failure
  report.build() writes the weekly report pages (jobreport/report.py)

Every step can be repeated: running a day twice gives the same tables.
"""

import json
import os
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

from . import getonbrd, sample

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "sql"
SEED_DIR = ROOT / "seeds"


class QualityError(RuntimeError):
    def __init__(self, failures):
        super().__init__("; ".join(f"{name}: {n} bad row(s)" for name, n in failures))
        self.failures = failures


def paths(data_dir=None):
    data = Path(data_dir or os.environ.get("JOBREPORT_DATA", ROOT / "data"))
    return data, data / "warehouse.duckdb"


def connect(data_dir=None):
    data, db = paths(data_dir)
    data.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("""CREATE TABLE IF NOT EXISTS raw.postings (
        run_date DATE NOT NULL, source VARCHAR NOT NULL, line INTEGER NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL, payload JSON NOT NULL)""")
    return con


def raw_file(day, source="sample", data_dir=None):
    data, _ = paths(data_dir)
    return data / "raw" / source / f"{day.isoformat()}.jsonl"


def extract(day, source="sample", input_path=None, data_dir=None):
    """Lands one day of raw postings as a JSON Lines file and returns its path and row count.

    source "sample" makes synthetic postings; source "file" copies input_path,
    which must already hold that day's postings in the raw format (README);
    source "getonbrd" takes the postings published that day from a Get on Board
    snapshot (input_path, written by `python -m jobreport fetch-getonbrd`).
    """
    out = raw_file(day, source, data_dir)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".part")
    if source in ("sample", "getonbrd"):
        if source == "getonbrd" and not input_path:
            raise ValueError("source 'getonbrd' needs input_path (a snapshot file)")
        rows = sample.postings_for(day) if source == "sample" else getonbrd.postings_for(day, input_path)
        with open(tmp, "w", encoding="utf-8") as fh:
            for p in rows:
                fh.write(json.dumps(p, ensure_ascii=False) + "\n")
        n = len(rows)
    elif source == "file":
        if not input_path:
            raise ValueError("source 'file' needs input_path")
        shutil.copyfile(input_path, tmp)
        with open(tmp, encoding="utf-8") as fh:
            n = sum(1 for line in fh if line.strip())
    else:
        raise ValueError(f"unknown source {source!r}")
    os.replace(tmp, out)  # the raw file appears whole or not at all
    return out, n


def load(day, source="sample", data_dir=None, con=None):
    """Replaces the day's rows in raw.postings with the landed file. Returns the row count."""
    path = raw_file(day, source, data_dir)
    if not path.exists():
        raise FileNotFoundError(f"{path} does not exist; run extract for {day} first")
    own = con is None
    con = con or connect(data_dir)
    rows = []
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            if line.strip():
                json.loads(line)  # a broken line stops the load instead of loading half a day
                rows.append((day, source, n, datetime.now(timezone.utc), line.strip()))
    con.execute("BEGIN")
    con.execute("DELETE FROM raw.postings WHERE run_date = ? AND source = ?", [day, source])
    if rows:
        con.executemany("INSERT INTO raw.postings VALUES (?, ?, ?, ?, ?)", rows)
    con.execute("COMMIT")
    if own:
        con.close()
    return len(rows)


def _seed(con, name):
    con.execute(f"CREATE OR REPLACE TABLE seeds.{name} AS SELECT * FROM read_csv(?, header=true, all_varchar=true)",
                [str(SEED_DIR / f"{name}.csv")])


def transform(data_dir=None, con=None):
    """Rebuilds every derived table from raw.postings. Returns row counts per table."""
    own = con is None
    con = con or connect(data_dir)
    for schema in ("seeds", "staging", "core", "mart"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for f in sorted(SEED_DIR.glob("*.csv")):
        _seed(con, f.stem)
    for f in sorted(SQL_DIR.glob("*.sql")):
        con.execute(f.read_text(encoding="utf-8"))
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in (
        "raw.postings", "staging.postings", "core.rejected", "core.reposts", "core.postings", "core.posting_skills",
        "mart.weekly_overview", "mart.weekly_country", "mart.weekly_skill")}
    if own:
        con.close()
    return counts


# Each check is a query that returns the rows that break a rule. Zero rows means pass.
CHECKS = {
    "core.postings: posting_id is unique":
        "SELECT posting_id FROM core.postings GROUP BY posting_id HAVING count(*) > 1",
    "core.postings: required fields are filled":
        "SELECT * FROM core.postings WHERE title IS NULL OR company IS NULL OR country_code IS NULL OR published_at IS NULL",
    "core.postings: country is a known country":
        "SELECT * FROM core.postings p WHERE NOT EXISTS (SELECT 1 FROM seeds.countries c WHERE c.country_code = p.country_code)",
    "core.postings: remote and seniority use the known values":
        "SELECT * FROM core.postings WHERE remote NOT IN ('remote','hybrid','onsite','unknown') OR seniority NOT IN ('junior','mid','senior','lead','unknown')",
    "core.postings: salary minimum is not above maximum":
        "SELECT * FROM core.postings WHERE salary_min_usd > salary_max_usd",
    "core.postings: monthly salary is between 150 and 40,000 USD":
        "SELECT * FROM core.postings WHERE salary_min_usd < 150 OR salary_max_usd > 40000",
    "core.postings: published no later than the day it was loaded":
        "SELECT * FROM core.postings WHERE CAST(published_at AS DATE) > run_date",
    "every raw row ends up in exactly one place":
        """SELECT * FROM (SELECT (SELECT count(*) FROM raw.postings) AS raw,
                  (SELECT count(*) FROM core.postings) + (SELECT count(*) FROM core.rejected) + (SELECT count(*) FROM core.reposts) AS out)
           WHERE raw <> out""",
    "mart.weekly_overview adds up to core.postings":
        "SELECT * FROM (SELECT (SELECT sum(postings) FROM mart.weekly_overview) s, (SELECT count(*) FROM core.postings) c) WHERE s <> c",
    "core.posting_skills points at existing postings":
        "SELECT * FROM core.posting_skills s WHERE NOT EXISTS (SELECT 1 FROM core.postings p WHERE p.posting_id = s.posting_id)",
}


def check(data_dir=None, con=None, min_rows_for=None):
    """Runs every check. Raises QualityError listing the failed ones; returns the number of checks run."""
    own = con is None
    con = con or connect(data_dir)
    failures = []
    for name, sql in CHECKS.items():
        n = con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
        if n:
            failures.append((name, n))
    if min_rows_for is not None:
        n = con.execute("SELECT count(*) FROM raw.postings WHERE run_date = ?", [min_rows_for]).fetchone()[0]
        if n == 0:
            failures.append((f"raw.postings has rows for {min_rows_for}", 1))
    if own:
        con.close()
    if failures:
        raise QualityError(failures)
    return len(CHECKS) + (min_rows_for is not None)


def run_day(day, source="sample", input_path=None, data_dir=None):
    extract(day, source, input_path, data_dir)
    con = connect(data_dir)
    try:
        load(day, source, data_dir, con=con)
        counts = transform(con=con)
        check(con=con, min_rows_for=day)
    finally:
        con.close()
    return counts


def backfill(start, end, source="sample", data_dir=None, input_path=None):
    """Extracts and loads every day from start to end (inclusive), then transforms and checks once.
    Re-running it gives the same tables, because each day's load replaces that day's rows."""
    from datetime import timedelta
    con = connect(data_dir)
    try:
        day, days = start, 0
        while day <= end:
            extract(day, source, input_path, data_dir)
            load(day, source, data_dir, con=con)
            day += timedelta(days=1)
            days += 1
        counts = transform(con=con)
        check(con=con)
    finally:
        con.close()
    return days, counts
