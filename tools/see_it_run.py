"""Runs the DAG with real Airflow, the way the README says, and opens the Airflow UI in Chrome.

    python tools/see_it_run.py

In Docker (python:3.13-slim with curl, limited to 4 CPUs) on a copy of the project:
1. pip install -r requirements.txt, then tools/check.sh (unit tests, retries, both gates, a 14-day backfill through
   the scheduler, the tables against a direct run), timed.
2. REAL=1 tools/full_backfill.sh: the real postings (the Get on Board snapshot in snapshots/, 88 days) through the
   scheduler, compared with a direct run on the same snapshot.
3. tools/full_backfill.sh: the whole 84-day backfill through the scheduler, timed, with every core and mart table
   compared with a direct run of the pipeline on the same days.
4. The Airflow UI on 127.0.0.1:13068: in Chrome the DAG page shows the runs.
The container is removed at the end. Needs Docker, Playwright and Chrome. Exit code 1 when a check fails.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
LIVE = "airflow-job-report-see-it-run"
PORT = 13068
results = []
RECORD = os.environ.get("RECORD_SHOTS")   # set by tools/record_run.py: the container log as it comes, and more pictures


def check(name, good, detail=""):
    results.append(bool(good))
    print(("ok   " if good else "FAIL ") + name, detail, flush=True)


def logs():
    ran = subprocess.run(["docker", "logs", LIVE], capture_output=True, timeout=60)
    return ran.stdout.decode("utf-8", "replace") + ran.stderr.decode("utf-8", "replace")


def running():
    return subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", LIVE], capture_output=True, timeout=30).stdout.strip() == b"true"


def main():
    subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)
    script = ("apt-get update -qq >/dev/null && apt-get install -y -qq curl >/dev/null 2>&1;"
              " mkdir /w && cd /src && tar --exclude=./data --exclude=./site --exclude=./airflow-home -cf - . | tar --no-same-owner -xf - -C /w && cd /w"
              " && pip install -q -r requirements.txt 2>&1 | tail -1; python --version; python -m airflow version;"
              " echo '== check'; s=$(date +%s); bash tools/check.sh 2>&1; echo \"check exit $? in $(( $(date +%s) - s )) s\";"
              " echo '== real'; REAL=1 bash tools/full_backfill.sh 2>&1; echo \"real exit $?\";"
              " echo '== full'; KEEP_UI=1 bash tools/full_backfill.sh 2>&1; echo \"full exit $?\"")
    started = subprocess.run(["docker", "run", "-d", "--name", LIVE, "--cpus=4", "-p", f"127.0.0.1:{PORT}:8080", "-v", f"{ROOT}:/src:ro",
                              "-v", "airflow-job-report-pip:/root/.cache/pip", "python:3.13-slim", "bash", "-c", script],
                             capture_output=True, timeout=300)
    if started.returncode:
        check("Airflow starts in Docker", False, started.stderr.decode(errors="replace")[-300:])
        return 1
    try:
        said = ""
        shown = 0
        deadline = time.time() + 3 * 3600
        while time.time() < deadline:
            said = logs()
            if RECORD:
                lines = said.splitlines()
                for line in lines[shown:]:
                    print("  | " + line[:300], flush=True)
                shown = len(lines)
            if "full backfill done" in said or "full exit" in said or not running():
                break
            time.sleep(10)
        print("     " + (re.search(r"Python \S+", said) or re.search(r"$", said)).group(0) + ", Airflow "
              + (re.search(r"^(\d+\.\d+\.\d+)\s*$", said, re.M) or re.search(r"()$", said)).group(1) + ", 4 CPUs")
        check_part = said[said.find("== check"):said.find("== real")]
        for line in re.findall(r"^(?:ok \d+ - |   ).*$", check_part, re.M):
            print("     " + line.strip()[:200])
        check("tools/check.sh passes", re.search(r"check exit 0", said) is not None,
              (re.search(r"all \d+ checks passed", said) or re.search(r"$", said)).group(0) + ", "
              + (re.search(r"check exit \d+ in (\d+ s)", said) or re.search(r"()$", said)).group(1)
              + ("" if "check exit 0" in said else "\n" + check_part[-2500:]))
        real = said[said.find("== real"):said.find("== full")]
        if "real exit 0" not in real:
            print(real[-4000:])
        for line in re.findall(r"^(?:real backfill:|task instances:|report runs:|week pages:|days without rows|report banner|rows |differing ).*$",
                               real, re.M):
            print("     real postings, " + line)
        runs = re.search(r"real backfill: (\d+) of 88 runs succeeded in (\d+) s", real)
        check("real postings (Get on Board snapshot), 88 days through the scheduler: 88 of 88 runs succeed",
              runs is not None and runs.group(1) == "88", f"in {runs.group(2)} s" if runs else real[-2500:])
        differing = re.findall(r"^differing (\S+) (\d+)", real, re.M)
        check("real postings: every core and mart table equals a direct run on the same snapshot, and the report says real postings",
              len(differing) == 8 and all(n == "0" for _, n in differing) and "report banner: real postings" in real)
        full = said[said.find("== full"):]
        if "full exit 0" not in full and "full backfill done" not in full:
            print(full[-4000:])
        for line in re.findall(r"^(?:full backfill:|task instances:|report runs:|week pages:|rows |differing ).*$", full, re.M):
            print("     " + line)
        runs = re.search(r"full backfill: (\d+) of 84 runs succeeded in (\d+) s", full)
        check("the 84-day backfill through the scheduler: 84 of 84 runs succeed", runs is not None and runs.group(1) == "84",
              f"in {runs.group(2)} s, {int(runs.group(2)) / 84:.1f} s per day" if runs else full[-2500:])
        differing = re.findall(r"^differing (\S+) (\d+)", full, re.M)
        check("every core and mart table equals a direct run of the same 84 days", len(differing) == 8 and all(n == "0" for _, n in differing))

        problems = []
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="chrome", headless=True)
            page = browser.new_page(viewport={"width": 1400, "height": 900})
            page.on("pageerror", lambda e: problems.append(str(e)))
            page.goto(f"http://127.0.0.1:{PORT}/dags/latam_job_report", timeout=60000)
            page.wait_for_function("document.body.innerText.includes('latam_job_report')", timeout=60000)
            page.wait_for_timeout(4000)
            text = page.inner_text("body")
            check("the Airflow UI shows the DAG in Chrome", "latam_job_report" in text, " ".join(text.split())[:200])
            page.screenshot(path=ROOT / "docs" / "airflow-dag.png")
            if RECORD:
                try:
                    page.goto(f"http://127.0.0.1:{PORT}/dags/latam_job_report/runs", timeout=60000)
                    page.wait_for_timeout(4000)
                    page.screenshot(path=str(pathlib.Path(RECORD) / "airflow-runs.png"))
                    print("     picture: the DAG's runs in the Airflow UI", flush=True)
                except Exception as e:
                    print(f"     picture of the runs failed: {e}", flush=True)
                # The weekly report pages the DAG wrote, copied out of the container and opened from disk.
                site = pathlib.Path(tempfile.mkdtemp(prefix="airflow-site-"))
                # tools/full_backfill.sh writes the pages into its own mktemp folder; the newest one is the 84-day run.
                found = subprocess.run(["docker", "exec", LIVE, "sh", "-c", "ls -dt /tmp/tmp.*/site | head -1"], capture_output=True, timeout=60)
                where = found.stdout.decode().strip() or "/w/site"
                subprocess.run(["docker", "cp", f"{LIVE}:{where}/.", str(site)], capture_output=True, timeout=120)
                pages = sorted(site.rglob("*.html"))
                print("     report pages copied from the container: " + str(len(pages)), flush=True)
                if pages:
                    first = next((x for x in pages if x.name == "index.html"), pages[-1])
                    page.goto(first.as_uri())
                    page.wait_for_timeout(500)
                    page.screenshot(path=str(pathlib.Path(RECORD) / "report-page.png"), full_page=True)
                shutil.rmtree(site, ignore_errors=True)
            check("no script errors in the UI", not problems, "; ".join(problems)[:400])
            browser.close()
    finally:
        subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)
    print(sum(results), "of", len(results))
    return 0 if all(results) else 1


if __name__ == "__main__":
    (ROOT / "docs").mkdir(exist_ok=True)
    sys.exit(main())
