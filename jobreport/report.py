"""Writes the weekly report as static HTML pages (no JavaScript, charts are inline SVG).

site/index.html          the latest full week
site/weeks/<monday>.html one page per week
site/weeks.json          the numbers behind every page
"""
import html
import json
from datetime import timedelta
from pathlib import Path

from . import pipeline

CSS = """
body{font:15px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;margin:0;color:#1d2430;background:#f6f7f9}
main{max-width:980px;margin:0 auto;padding:24px 20px 60px}
h1{font-size:26px;margin:0 0 4px}h2{font-size:18px;margin:32px 0 8px}
.sub{color:#5b6472;margin:0 0 16px}
.banner{background:#fff4d6;border:1px solid #e8cf86;border-radius:8px;padding:10px 14px;margin:12px 0 20px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}
.tile{background:#fff;border:1px solid #dde1e7;border-radius:8px;padding:12px 14px}
.tile b{display:block;font-size:24px}.tile span{color:#5b6472;font-size:13px}
.up{color:#17803d}.down{color:#b42318}
table{border-collapse:collapse;width:100%;background:#fff;border:1px solid #dde1e7;border-radius:8px}
th,td{text-align:left;padding:6px 10px;border-bottom:1px solid #eceef2;font-size:14px}
th{background:#fafbfc;font-weight:600}td.n{text-align:right;font-variant-numeric:tabular-nums}
.bar{display:inline-block;height:10px;background:#3b6fd6;border-radius:2px;vertical-align:middle}
svg text{font:12px system-ui,sans-serif;fill:#5b6472}
nav a{margin-right:10px}footer{margin-top:40px;color:#5b6472;font-size:13px}
"""


def _q(con, sql, params=()):
    cur = con.execute(sql, list(params))
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _num(v, digits=0):
    if v is None:
        return "n/a"
    return f"{v:,.{digits}f}"


def _pct(v):
    return "n/a" if v is None else f"{v * 100:.1f}%"


def _change(now, before, pct_points=False):
    if now is None or before is None:
        return ""
    if pct_points:
        d = (now - before) * 100
        txt = f"{d:+.1f} pts"
    else:
        if not before:
            return ""
        d = (now - before) / before * 100
        txt = f"{d:+.1f}%"
    cls = "up" if d > 0 else "down" if d < 0 else ""
    return f'<span class="{cls}">{txt}</span>'


def collect(con, week):
    """Every number one weekly page shows, as plain Python data."""
    prev = week - timedelta(days=7)
    four_back = week - timedelta(days=28)
    window_start = week - timedelta(days=21)
    overview = _q(con, "SELECT * FROM mart.weekly_overview WHERE week_start <= ? ORDER BY week_start", [week])
    by_week = {r["week_start"]: r for r in overview}
    this = by_week[week]
    last = by_week.get(prev)
    countries = _q(con, """
        SELECT c.country_code, c.country_name, c.postings, c.remote_postings, c.median_salary_usd,
               p.postings AS postings_prev
        FROM mart.weekly_country c
        LEFT JOIN mart.weekly_country p ON p.country_code = c.country_code AND p.week_start = ?
        WHERE c.week_start = ? ORDER BY c.postings DESC, c.country_code""", [prev, week])
    skills = _q(con, """
        SELECT s.skill, s.category, s.postings, s.share, b.share AS share_4w_ago
        FROM mart.weekly_skill s
        LEFT JOIN mart.weekly_skill b ON b.skill = s.skill AND b.week_start = ?
        WHERE s.week_start = ? ORDER BY s.share DESC, s.skill LIMIT 15""", [four_back, week])
    movers = _q(con, """
        SELECT s.skill, s.share, b.share AS share_4w_ago, s.share - b.share AS change
        FROM mart.weekly_skill s JOIN mart.weekly_skill b ON b.skill = s.skill AND b.week_start = ?
        WHERE s.week_start = ? ORDER BY abs(s.share - b.share) DESC, s.skill LIMIT 6""", [four_back, week])
    salaries = _q(con, """
        SELECT role_family, count(salary_mid_usd) AS with_salary,
               quantile_cont(salary_mid_usd, 0.25) AS p25, median(salary_mid_usd) AS median,
               quantile_cont(salary_mid_usd, 0.75) AS p75
        FROM core.postings
        WHERE week_start BETWEEN ? AND ? AND salary_mid_usd IS NOT NULL
        GROUP BY role_family HAVING count(salary_mid_usd) >= 20 ORDER BY median DESC""", [window_start, week])
    seniority = _q(con, """
        SELECT seniority, count(*) AS postings, median(salary_mid_usd) AS median
        FROM core.postings WHERE week_start = ? GROUP BY seniority
        ORDER BY CASE seniority WHEN 'junior' THEN 1 WHEN 'mid' THEN 2 WHEN 'senior' THEN 3 WHEN 'lead' THEN 4 ELSE 5 END""",
                   [week])
    pipeline_counts = _q(con, """
        SELECT (SELECT count(*) FROM raw.postings WHERE run_date BETWEEN ? AND ?) AS raw_rows,
               (SELECT count(*) FROM core.rejected WHERE run_date BETWEEN ? AND ?) AS rejected,
               (SELECT count(*) FROM core.reposts WHERE run_date BETWEEN ? AND ?) AS reposts""",
                         [week, week + timedelta(days=6)] * 3)[0]
    return {
        "week_start": week, "previous_week": prev if last else None,
        "this": this, "last": last, "history": overview,
        "countries": countries, "skills": skills, "movers": movers,
        "salaries": salaries, "salary_window_start": window_start,
        "seniority": seniority, "pipeline": pipeline_counts,
    }


def _bar_chart(history, week):
    w, h, pad = 900, 180, 28
    n = len(history)
    top = max(r["postings"] for r in history) or 1
    bw = (w - pad * 2) / n
    parts = [f'<svg viewBox="0 0 {w} {h + 30}" width="100%" role="img" aria-label="Postings per week">']
    for i, r in enumerate(history):
        bh = r["postings"] / top * (h - 20)
        x = pad + i * bw + 4
        y = h - bh
        fill = "#3b6fd6" if r["week_start"] == week else "#b7c7ea"
        parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw - 8:.1f}" height="{bh:.1f}" fill="{fill}">'
                     f'<title>{r["week_start"]}: {r["postings"]} postings</title></rect>')
        parts.append(f'<text x="{x + (bw - 8) / 2:.1f}" y="{y - 4:.1f}" text-anchor="middle">{r["postings"]}</text>')
        parts.append(f'<text x="{x + (bw - 8) / 2:.1f}" y="{h + 16}" text-anchor="middle">'
                     f'{r["week_start"].strftime("%b %d")}</text>')
    parts.append("</svg>")
    return "".join(parts)


def _salary_chart(rows):
    if not rows:
        return "<p>Not enough postings with a salary.</p>"
    w, row_h, left = 900, 30, 190
    top = max(r["p75"] for r in rows) * 1.1
    scale = (w - left - 60) / top
    h = row_h * len(rows) + 30
    parts = [f'<svg viewBox="0 0 {w} {h}" width="100%" role="img" aria-label="Monthly salary range by role">']
    for t in range(0, int(top) + 1, 1000):
        x = left + t * scale
        parts.append(f'<line x1="{x:.1f}" y1="0" x2="{x:.1f}" y2="{h - 22}" stroke="#eceef2"/>')
        parts.append(f'<text x="{x:.1f}" y="{h - 6}" text-anchor="middle">{t // 1000}k</text>')
    for i, r in enumerate(rows):
        y = i * row_h + 8
        parts.append(f'<text x="{left - 10}" y="{y + 12}" text-anchor="end">{html.escape(r["role_family"])}</text>')
        parts.append(f'<rect x="{left + r["p25"] * scale:.1f}" y="{y}" width="{(r["p75"] - r["p25"]) * scale:.1f}" '
                     f'height="16" fill="#b7c7ea" rx="3"><title>{html.escape(r["role_family"])}: '
                     f'25% earn under {r["p25"]:,.0f}, 75% under {r["p75"]:,.0f}</title></rect>')
        parts.append(f'<rect x="{left + r["median"] * scale - 1.5:.1f}" y="{y - 2}" width="3" height="20" fill="#1d3f8f"/>')
        parts.append(f'<text x="{left + r["p75"] * scale + 6:.1f}" y="{y + 12}">{r["median"]:,.0f}</text>')
    parts.append("</svg>")
    return "".join(parts)


def _banner(data):
    if data.get("sources") == ["getonbrd"]:
        return (f'<div class="banner"><b>Real postings</b> from <a href="https://www.getonbrd.com">Get on Board</a>, a tech job '
                f'board for Latin America, read through its public API (postings up to {data["last_day"].strftime("%B %d, %Y")}). '
                "Only jobs still open when they were read are listed, so earlier weeks show fewer postings than they had at the time. "
                "Most postings are from Chilean companies. Skills come from the board's own tags and the job title.</div>")
    return ('<div class="banner"><b>Synthetic data.</b> Every posting on this page was made up by the project\'s sample generator,\n'
            "so the page can be built without network access. The numbers show what the pipeline does, not the real job market.</div>")


def render(data, weeks):
    week = data["week_start"]
    t, last = data["this"], data["last"] or {}
    e = html.escape
    nav = " ".join(
        (f"<b>{w.strftime('%b %d')}</b>" if w == week else f'<a href="{w.isoformat()}.html">{w.strftime("%b %d")}</a>')
        for w in weeks)
    tiles = f"""
<div class="tiles">
 <div class="tile"><b>{_num(t['postings'])}</b><span>new postings {_change(t['postings'], last.get('postings'))} vs last week</span></div>
 <div class="tile"><b>{_num(t['companies'])}</b><span>companies hiring</span></div>
 <div class="tile"><b>{_pct(t['remote_share'])}</b><span>fully remote {_change(t['remote_share'], last.get('remote_share'), True)}</span></div>
 <div class="tile"><b>{_num(t['median_salary_usd'])} USD</b><span>median monthly salary, {_num(t['with_salary'])} postings with a salary</span></div>
</div>"""
    top_c = max([c["postings"] for c in data["countries"]] or [1])
    country_rows = "".join(
        f"<tr><td>{e(c['country_name'])}</td><td class=n>{c['postings']}</td>"
        f"<td><span class=bar style='width:{c['postings'] / top_c * 160:.0f}px'></span></td>"
        f"<td class=n>{_change(c['postings'], c['postings_prev'])}</td>"
        f"<td class=n>{_pct(c['remote_postings'] / c['postings'])}</td><td class=n>{_num(c['median_salary_usd'])}</td></tr>"
        for c in data["countries"])
    skill_rows = "".join(
        f"<tr><td>{e(s['skill'])}</td><td>{e(s['category'])}</td><td class=n>{s['postings']}</td>"
        f"<td class=n>{_pct(s['share'])}</td><td class=n>{_change(s['share'], s['share_4w_ago'], True)}</td></tr>"
        for s in data["skills"])
    movers = "".join(
        f"<li><b>{e(m['skill'])}</b>: {_pct(m['share_4w_ago'])} to {_pct(m['share'])} of postings</li>"
        for m in data["movers"])
    sen_rows = "".join(
        f"<tr><td>{e(s['seniority'])}</td><td class=n>{s['postings']}</td><td class=n>{_num(s['median'])}</td></tr>"
        for s in data["seniority"])
    p = data["pipeline"]
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>LatAm Tech Job Report, week of {week.isoformat()}</title><style>{CSS}</style></head>
<body><main>
<h1>LatAm Tech Job Report</h1>
<p class="sub">Week of {week.strftime('%B %d, %Y')} (Monday to Sunday). Software jobs posted in 9 Latin American countries.</p>
{_banner(data)}
<nav>Weeks: {nav}</nav>
<h2>This week</h2>{tiles}
<h2>Postings per week</h2>{_bar_chart(data['history'], week)}
<h2>By country</h2>
<table><tr><th>Country</th><th>Postings</th><th></th><th>vs last week</th><th>Remote</th><th>Median USD/month</th></tr>{country_rows}</table>
<h2>Most requested skills</h2>
<table><tr><th>Skill</th><th>Category</th><th>Postings</th><th>Share</th><th>vs 4 weeks ago</th></tr>{skill_rows}</table>
<h2>Biggest changes over 4 weeks</h2><ul>{movers}</ul>
<h2>Monthly salary by role</h2>
<p class="sub">Postings from {data['salary_window_start'].strftime('%b %d')} to the end of this week. The bar runs from the
25th to the 75th percentile; the dark line and the number are the median, in US dollars per month. Local currencies
are converted with fixed example rates from seeds/fx_rates.csv.</p>
{_salary_chart(data['salaries'])}
<h2>By seniority</h2>
<table><tr><th>Seniority</th><th>Postings</th><th>Median USD/month</th></tr>{sen_rows}</table>
<footer>Pipeline this week: {p['raw_rows']} raw rows loaded, {p['rejected']} rejected (missing fields),
{p['reposts']} dropped as reposts of a job already counted.</footer>
</main></body></html>
"""


def _jsonable(o):
    if hasattr(o, "isoformat"):
        return o.isoformat()
    raise TypeError(type(o))


def build(site_dir, data_dir=None, con=None):
    """Writes one page per complete week. Returns the list of weeks written."""
    own = con is None
    con = con or pipeline.connect(data_dir)
    try:
        last_day = con.execute("SELECT max(run_date) FROM raw.postings").fetchone()[0]
        weeks = [r[0] for r in con.execute(
            "SELECT week_start FROM mart.weekly_overview WHERE week_start + 6 <= ? ORDER BY 1", [last_day]).fetchall()]
        sources = [r[0] for r in con.execute("SELECT DISTINCT source FROM raw.postings ORDER BY 1").fetchall()]
        site = Path(site_dir)
        (site / "weeks").mkdir(parents=True, exist_ok=True)
        everything = {}
        for w in weeks:
            data = collect(con, w)
            data["sources"], data["last_day"] = sources, last_day
            (site / "weeks" / f"{w.isoformat()}.html").write_text(render(data, weeks), encoding="utf-8")
            everything[w.isoformat()] = data
        if weeks:
            latest = (site / "weeks" / f"{weeks[-1].isoformat()}.html").read_text(encoding="utf-8")
            (site / "index.html").write_text(latest.replace('href="', 'href="weeks/'), encoding="utf-8")
        (site / "weeks.json").write_text(json.dumps(everything, default=_jsonable, indent=1), encoding="utf-8")
    finally:
        if own:
            con.close()
    return weeks
