"""A real source: the public API of Get on Board (getonbrd.com), a tech job board for Latin America.

    python -m jobreport fetch-getonbrd --out snapshots/getonbrd-YYYY-MM-DD.jsonl

Reads every open job in the tech categories below through the documented public API
(https://api-doc.getonbrd.com, no key needed), one request per second, and writes one posting per line
in the pipeline's raw format (README, "Using a real source"). The pipeline then loads it with
`--source getonbrd --input <snapshot>`: each day's file holds the postings published that day.

What the snapshot keeps: id, title, company, country, remote type, seniority, salary, Get on Board's own
skill tags, publication time and link. It leaves out the posting texts, so a snapshot can be kept in the
repository without copying anyone's job description; skills are then found in the tags and the title.

Only jobs that are still open are listed, so older weeks hold fewer postings than they had at the time.
"""
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

API = "https://www.getonbrd.com/api/v0"
CATEGORIES = ["programming", "data-science-analytics", "sysadmin-devops-qa", "machine-learning-ai",
              "mobile-developer", "cybersecurity"]
USER_AGENT = "latam-job-report (+https://github.com/LukasCS/latam-job-report)"

REMOTE = {"fully_remote": "fully remote", "remote_local": "remote", "temporarily_remote": "remote",
          "hybrid": "hybrid", "no_remote": "onsite"}
SENIORITY = {"no_experience_required": "trainee", "junior": "junior", "semi_senior": "semi senior",
             "senior": "senior", "expert": "lead"}


def _get(path, params, pause):
    url = f"{API}/{path}?" + urllib.parse.urlencode(params)
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.load(resp)
            time.sleep(pause)
            return data
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return None
            if attempt == 3:
                raise
            time.sleep(5 * (attempt + 1))
        except urllib.error.URLError:
            if attempt == 3:
                raise
            time.sleep(5 * (attempt + 1))


def to_raw(job):
    """One API job as one posting in the pipeline's raw format."""
    a = job["attributes"]
    company = ((a.get("company") or {}).get("data") or {}).get("attributes") or {}
    places = [c for c in a.get("countries") or [] if c and c.lower() != "remote"]
    country = places[0] if places else (company.get("country") or "")
    seniority = ((a.get("seniority") or {}).get("data") or {}).get("attributes", {}).get("locale_key")
    tags = [t["attributes"]["name"] for t in ((a.get("tags") or {}).get("data") or [])]
    salary = None
    if a.get("min_salary") or a.get("max_salary"):
        salary = {"min": a.get("min_salary") or a.get("max_salary"), "max": a.get("max_salary") or a.get("min_salary"),
                  "currency": "USD", "period": "month"}
    published = datetime.fromtimestamp(a["published_at"], tz=timezone.utc)
    return {
        "source_id": job["id"],
        "title": a.get("title"),
        "company": company.get("name"),
        "country": country,
        "city": None,
        "remote": REMOTE.get(a.get("remote_modality") or "", "remote" if a.get("remote") else None),
        "seniority": SENIORITY.get(seniority),
        "salary": salary,
        "tags": tags,
        "description_html": "",
        "published_at": published.isoformat().replace("+00:00", "Z"),
        "url": f"https://www.getonbrd.com/jobs/{job['id']}",
    }


def fetch(categories=CATEGORIES, pause=1.0, log=print):
    """Every open job in the categories, as raw postings, each job once."""
    seen, out = set(), []
    expand = json.dumps(["company", "seniority", "tags"])
    for cat in categories:
        page, pages = 1, 1
        while page <= pages:
            data = _get(f"categories/{cat}/jobs", {"per_page": 100, "page": page, "expand": expand}, pause)
            if data is None:
                log(f"{cat}: no such category")
                break
            pages = data.get("meta", {}).get("total_pages", 1)
            for job in data["data"]:
                if job["id"] not in seen:
                    seen.add(job["id"])
                    out.append(to_raw(job))
            page += 1
        log(f"{cat}: {pages} page(s), {len(out)} distinct jobs so far")
    return out


def write_snapshot(path, postings):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    postings = sorted(postings, key=lambda p: (p["published_at"], p["source_id"]))
    tmp = path.with_suffix(".part")
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        for p in postings:
            fh.write(json.dumps(p, ensure_ascii=False, sort_keys=True) + "\n")
    tmp.replace(path)
    return len(postings)


def postings_for(day, snapshot):
    """The snapshot's postings published on that day (UTC)."""
    with open(snapshot, encoding="utf-8") as fh:
        return [p for p in map(json.loads, filter(str.strip, fh)) if p["published_at"][:10] == day.isoformat()]
