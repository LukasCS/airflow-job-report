#!/usr/bin/env bash
# The README's main measurement: the whole 84-day backfill (2026-09-14 to 2026-12-06) through the real scheduler,
# then the tables compared with a direct run of the pipeline on the same days. Leaves the API server (and the UI)
# running on port 8080 when KEEP_UI=1, so tools/see_it_run.py can open it in Chrome; otherwise it stops them.
# Usage: tools/full_backfill.sh   ($AIRFLOW_PY as in tools/check.sh)
#        REAL=1 tools/full_backfill.sh   the real postings: the Get on Board snapshot, 88 days to 2026-12-10
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${AIRFLOW_PY:-python3}
AF="$PY -m airflow"
PORT=${PORT:-8080}
FROM=2026-09-14 TO=2026-12-06 DAYS=84 CONF="{}" DIRECT=()
if [ "${REAL:-0}" = 1 ]; then
  SNAPSHOT="$PWD/snapshots/getonbrd-2026-12-11.jsonl"
  TO=2026-12-10 DAYS=88
  CONF="{\"snapshot\": \"$SNAPSHOT\", \"allow_empty_days\": true, \"min_average_to_compare\": 20}"
  DIRECT=(--source getonbrd --input "$SNAPSHOT")
fi
WORK=$(mktemp -d)
export AIRFLOW_HOME="$WORK/airflow" AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__BASE_URL="http://localhost:$PORT" AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:$PORT/execution/"
export AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE=False AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True
export JOBREPORT_DATA="$WORK/data" JOBREPORT_SITE="$WORK/site"
trap 'echo "failed at line $LINENO"; for f in migrate api scheduler dagproc backfill; do echo "== $f.log"; tail -20 "$WORK/$f.log" 2>/dev/null; done' ERR
sql() { "$PY" -c "import sqlite3,sys; print(sqlite3.connect('$AIRFLOW_HOME/airflow.db').execute(sys.argv[1]).fetchone()[0])" "$1"; }

$AF db migrate >"$WORK/migrate.log" 2>&1
# The backfill is created before the scheduler and the DAG processor start: with SQLite, creating 84 runs while
# they write to the same file failed with "database is locked" (2026-12-11).
$AF dags reserialize >"$WORK/reserialize.log" 2>&1
$AF dags unpause latam_job_report >/dev/null 2>&1
start=$(date +%s)
$AF backfill create --dag-id latam_job_report --from-date "$FROM" --to-date "$TO" --max-active-runs 1 \
  --dag-run-conf "$CONF" >"$WORK/backfill.log" 2>&1
$AF api-server --host 0.0.0.0 --port "$PORT" >"$WORK/api.log" 2>&1 &
$AF scheduler >"$WORK/scheduler.log" 2>&1 &
$AF dag-processor >"$WORK/dagproc.log" 2>&1 &
for i in $(seq 1 1800); do
  [ "$(sql "SELECT count(*) FROM dag_run WHERE run_type = 'backfill' AND state IN ('queued', 'running')")" -eq 0 ] && break
  sleep 2
done
secs=$(( $(date +%s) - start ))
label=$([ "${REAL:-0}" = 1 ] && echo "real backfill" || echo "full backfill")
echo "$label: $(sql "SELECT count(*) FROM dag_run WHERE run_type = 'backfill' AND state = 'success'") of $DAYS runs succeeded in $secs s"
echo "task instances: $(sql "SELECT count(*) FROM task_instance") ; retries: $(sql "SELECT count(*) FROM task_instance WHERE try_number > 1")"
echo "report runs: $(sql "SELECT count(*) FROM task_instance WHERE task_id = 'publish_report' AND state = 'success'") published, $(sql "SELECT count(*) FROM task_instance WHERE task_id = 'publish_report' AND state = 'skipped'") skipped"
echo "week pages: $(ls "$JOBREPORT_SITE/weeks" 2>/dev/null | wc -l)"
if [ "${REAL:-0}" = 1 ]; then
  echo "days without rows, let through by both gates: $(ls "$JOBREPORT_DATA/raw/getonbrd" | while read -r f; do [ -s "$JOBREPORT_DATA/raw/getonbrd/$f" ] || echo "$f"; done | wc -l)"
  grep -q "Real postings" "$JOBREPORT_SITE/index.html" && echo "report banner: real postings"
fi

"$PY" -m jobreport --data "$WORK/direct" backfill --start "$FROM" --end "$TO" "${DIRECT[@]}" >/dev/null 2>&1
"$PY" - "$JOBREPORT_DATA/warehouse.duckdb" "$WORK/direct/warehouse.duckdb" <<'PYEOF'
import sys, duckdb
con = duckdb.connect(sys.argv[1], read_only=True)
con.execute(f"ATTACH '{sys.argv[2]}' AS direct (READ_ONLY)")
for t in ("raw.postings", "core.postings", "core.rejected", "core.reposts", "core.posting_skills"):
    print(f"rows {t} {con.execute(f'SELECT count(*) FROM {t}').fetchone()[0]}")
for t in ("core.postings", "core.rejected", "core.reposts", "core.posting_skills",
          "mart.weekly_overview", "mart.weekly_country", "mart.weekly_skill", "mart.weekly_salary"):
    a = con.execute(f"SELECT count(*) FROM (SELECT * FROM {t} EXCEPT ALL SELECT * FROM direct.{t})").fetchone()[0]
    b = con.execute(f"SELECT count(*) FROM (SELECT * FROM direct.{t} EXCEPT ALL SELECT * FROM {t})").fetchone()[0]
    print(f"differing {t} {a + b}")
PYEOF
echo "$label done"
if [ "${KEEP_UI:-0}" = 1 ]; then
  wait
else
  kill $(jobs -p) 2>/dev/null || true
  wait 2>/dev/null || true
fi
