#!/usr/bin/env bash
# Runs the DAG for real with Airflow on a throwaway Airflow home and data folder:
#   unit tests, one day with a flaky source (retries), a bad file (quality gate),
#   a too-small file (volume gate), and a 14-day backfill through the scheduler.
# Usage: tools/check.sh   ($AIRFLOW_PY: the Python that has apache-airflow and duckdb, default python3;
#                          $PORT: free port for the Airflow API server, default 18080)
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${AIRFLOW_PY:-python3}
AF="$PY -m airflow"
PORT=${PORT:-18080}
WORK=$(mktemp -d)
PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; sleep 1; if [ "${DONE:-0}" = 1 ]; then rm -rf "$WORK"; else echo "kept logs in $WORK"; fi; }
trap cleanup EXIT
export AIRFLOW_HOME="$WORK/airflow" AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__BASE_URL="http://localhost:$PORT" AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:$PORT/execution/"
export AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE=False   # only the backfill below creates runs
export JOBREPORT_DATA="$WORK/data" JOBREPORT_SITE="$WORK/site" JOBREPORT_RETRY_DELAY_SECONDS=1
pass=0
ok() { pass=$((pass + 1)); echo "ok $pass - $1"; }
states() {  # task states of the newest run of the DAG, as "task=state" pairs
  "$PY" - "$AIRFLOW_HOME/airflow.db" <<'PYEOF'
import sqlite3, sys
c = sqlite3.connect(sys.argv[1])
run = c.execute("SELECT run_id FROM dag_run ORDER BY id DESC LIMIT 1").fetchone()[0]
print(" ".join(f"{t}={s}:{n}" for t, s, n in c.execute(
    "SELECT task_id, state, try_number FROM task_instance WHERE run_id = ? ORDER BY task_id", [run])))
PYEOF
}

"$PY" -m unittest discover -s tests -t . >"$WORK/tests.log" 2>&1 || { cat "$WORK/tests.log"; exit 1; }
ok "unit tests: $(grep -o 'Ran [0-9]* tests' "$WORK/tests.log")"

$AF db migrate >"$WORK/migrate.log" 2>&1
$AF dags reserialize >"$WORK/reserialize.log" 2>&1
$AF dags list-import-errors 2>&1 | grep -q "No data found"
ok "Airflow database created and the DAG parses with no import errors"

# 1. A source that fails twice and then works: extract is retried and the run succeeds.
JOBREPORT_FAIL_FIRST_TRIES=2 $AF dags test latam_job_report 2026-09-14 >"$WORK/t1.log" 2>&1
s=$(states); echo "   $s"
echo "$s" | grep -q "extract=success:3" && echo "$s" | grep -q "quality_gate=success:1" \
  && echo "$s" | grep -q "publish_report=skipped" || exit 1
ok "flaky source: extract failed twice, succeeded on try 3, every check passed, Monday report skipped"

# 2. A source that never works: 1 try plus 3 retries, then the run fails and nothing downstream runs.
JOBREPORT_FAIL_FIRST_TRIES=9 $AF dags test latam_job_report 2026-09-15 >"$WORK/t2.log" 2>&1 || true
s=$(states); echo "   $s"
echo "$s" | grep -q "extract=failed:4" && echo "$s" | grep -q "load=upstream_failed" || exit 1
ok "source down: extract gave up after 4 tries and load did not run"

# 3. A file with a posting dated after its load day: the quality gate fails once, with no retry.
printf '{"source_id":"X1","title":"Backend Developer","company":"Acme","country":"Chile","published_at":"2027-01-01T10:00:00-03:00"}\n' >"$WORK/future.jsonl"
$AF dags test latam_job_report 2026-09-16 -c "{\"input\": \"$WORK/future.jsonl\"}" >"$WORK/t3.log" 2>&1 || true
s=$(states); echo "   $s"
echo "$s" | grep -q "quality_gate=failed:1" && echo "$s" | grep -q "week_complete=upstream_failed" || exit 1
grep -q "published no later than the day it was loaded" "$WORK/t3.log"
ok "future-dated posting: quality gate failed on its only try and the report did not run"

# 4. One week of history, then a Monday with only 1 posting: the volume gate stops it before loading.
rm -rf "$JOBREPORT_DATA"
"$PY" -m jobreport --data "$JOBREPORT_DATA" backfill --start 2026-09-14 --end 2026-09-27 >/dev/null 2>&1
printf '{"source_id":"X2","title":"QA Engineer","company":"Acme","country":"Chile","published_at":"2026-09-28T10:00:00-03:00"}\n' >"$WORK/small.jsonl"
$AF dags test latam_job_report 2026-09-28 -c "{\"input\": \"$WORK/small.jsonl\"}" >"$WORK/t4.log" 2>&1 || true
s=$(states); echo "   $s"
echo "$s" | grep -q "volume_gate=failed:1" && echo "$s" | grep -q "load=upstream_failed" || exit 1
ok "1 posting on a Monday after Mondays with about 60: volume gate failed before loading"

# 5. Backfill 14 days through the real scheduler, one run at a time.
rm -rf "$JOBREPORT_DATA" "$JOBREPORT_SITE"
# The backfill is created before the scheduler and the DAG processor start: with SQLite, creating the runs while
# they write to the same file can fail with "database is locked" (seen 2026-12-11).
$AF dags unpause latam_job_report >/dev/null 2>&1
start=$(date +%s)
$AF backfill create --dag-id latam_job_report --from-date 2026-10-05 --to-date 2026-10-18 --max-active-runs 1 >"$WORK/backfill.log" 2>&1 \
  || { tail -20 "$WORK/backfill.log"; exit 1; }
$AF api-server --port "$PORT" >"$WORK/api.log" 2>&1 & PIDS+=($!)
$AF scheduler >"$WORK/scheduler.log" 2>&1 & PIDS+=($!)
$AF dag-processor >"$WORK/dagproc.log" 2>&1 & PIDS+=($!)
for i in $(seq 1 300); do
  left=$("$PY" -c "
import sqlite3; c = sqlite3.connect('$AIRFLOW_HOME/airflow.db')
print(c.execute(\"SELECT count(*) FROM dag_run WHERE run_type = 'backfill' AND state IN ('queued', 'running')\").fetchone()[0])")
  [ "$left" -eq 0 ] && break
  sleep 2
done
secs=$(( $(date +%s) - start ))
good=$("$PY" -c "
import sqlite3; c = sqlite3.connect('$AIRFLOW_HOME/airflow.db')
print(c.execute(\"SELECT count(*) FROM dag_run WHERE run_type = 'backfill' AND state = 'success'\").fetchone()[0])")
[ "$good" -eq 14 ] || { echo "backfill: $good of 14 runs succeeded"; exit 1; }
ok "backfill of 2026-10-05 to 2026-10-18 through the scheduler: 14 of 14 runs succeeded in ${secs} s"

# The warehouse the DAG built must equal a direct run of the same 14 days.
"$PY" -m jobreport --data "$WORK/direct" backfill --start 2026-10-05 --end 2026-10-18 >/dev/null 2>&1
"$PY" - "$JOBREPORT_DATA/warehouse.duckdb" "$WORK/direct/warehouse.duckdb" <<'PYEOF'
import sys, duckdb
con = duckdb.connect(sys.argv[1], read_only=True)
con.execute(f"ATTACH '{sys.argv[2]}' AS direct (READ_ONLY)")
for t in ("core.postings", "core.rejected", "core.reposts", "core.posting_skills", "mart.weekly_overview", "mart.weekly_skill"):
    cols = "*" if t.startswith("mart") else "posting_id"
    a = con.execute(f"SELECT count(*) FROM (SELECT {cols} FROM {t} EXCEPT ALL SELECT {cols} FROM direct.{t})").fetchone()[0]
    b = con.execute(f"SELECT count(*) FROM (SELECT {cols} FROM direct.{t} EXCEPT ALL SELECT {cols} FROM {t})").fetchone()[0]
    assert a == b == 0, (t, a, b)
print("   postings", con.execute("SELECT count(*) FROM core.postings").fetchone()[0])
PYEOF
ls "$JOBREPORT_SITE/weeks" | grep -qx "2026-10-12.html"
[ "$(ls "$JOBREPORT_SITE/weeks" | wc -l)" -eq 2 ]
ok "backfilled tables equal a direct run of the same days; report published for the 2 full weeks"

DONE=1
echo "all $pass checks passed"
