"""Synthetic job postings for Latin American tech jobs.

This workspace could not reach any public job board, so the pipeline is
exercised with postings made up here. They are generated from a fixed seed per
day, so every run of the same day gives the same postings. They are made to be
untidy in the ways real job-board data is untidy: country names in Spanish,
Portuguese and English, seniority spelled several ways, salaries in local
currencies, per month or per year, swapped minimum and maximum, a few absurd
amounts, missing companies, HTML in descriptions, and the same job posted again
a few days later under a new id.

Nothing here describes a real company or a real job market.
"""

import hashlib
import random
from datetime import date, datetime, timedelta, timezone

COUNTRIES = [  # code, weight, spellings, cities, currency, salary factor
    ("BR", 26, ["Brasil", "Brazil", "BR"], ["São Paulo", "Rio de Janeiro", "Belo Horizonte", "Curitiba"], "BRL", 0.95),
    ("MX", 20, ["México", "Mexico", "MX"], ["Ciudad de México", "Guadalajara", "Monterrey"], "MXN", 1.0),
    ("CL", 15, ["Chile", "CL"], ["Santiago", "Valparaíso", "Concepción"], "CLP", 1.05),
    ("CO", 14, ["Colombia", "CO"], ["Bogotá", "Medellín", "Cali"], "COP", 0.85),
    ("AR", 12, ["Argentina", "AR"], ["Buenos Aires", "Córdoba", "Rosario"], "ARS", 0.9),
    ("PE", 5, ["Perú", "Peru", "PE"], ["Lima", "Arequipa"], "PEN", 0.8),
    ("UY", 4, ["Uruguay", "UY"], ["Montevideo"], "UYU", 1.1),
    ("CR", 2, ["Costa Rica", "CR"], ["San José"], "CRC", 1.0),
    ("EC", 2, ["Ecuador", "EC"], ["Quito", "Guayaquil"], "USD", 0.8),
]
FX = {"USD": 1, "ARS": 1000, "BRL": 5.4, "CLP": 950, "COP": 4000, "CRC": 510, "MXN": 18.5, "PEN": 3.75, "UYU": 40}

ROLES = [  # title words by language, base monthly USD for a mid level, skill pool
    ("backend", ["Backend Developer", "Desarrollador Backend", "Desenvolvedor Back-end", "Backend Engineer"], 2600,
     ["Python", "Django", "FastAPI", "Java", "Spring Boot", "Go", "Golang", "Node.js", "PHP", "Laravel", "PostgreSQL", "AWS", "Docker", "Ruby on Rails", ".NET", "C#"]),
    ("frontend", ["Frontend Developer", "Desarrollador Frontend", "Desenvolvedor Front-end", "Frontend Engineer"], 2300,
     ["React", "TypeScript", "JavaScript", "Angular", "Vue", "jQuery", "CSS"]),
    ("full stack", ["Full Stack Developer", "Desarrollador Full Stack", "Desenvolvedor Fullstack"], 2500,
     ["React", "Node.js", "TypeScript", "Python", "PostgreSQL", "AWS", "Docker", "PHP", "Laravel", "jQuery"]),
    ("data engineering", ["Data Engineer", "Ingeniero de Datos", "Engenheiro de Dados", "Analytics Engineer"], 2900,
     ["Python", "SQL", "Spark", "Airflow", "dbt", "AWS", "GCP", "Azure", "Power BI"]),
    ("data science and ML", ["Data Scientist", "Machine Learning Engineer", "Científico de Datos", "AI Engineer", "Cientista de Dados"], 3100,
     ["Python", "PyTorch", "TensorFlow", "SQL", "LLM", "RAG", "GenAI", "AWS", "GCP"]),
    ("devops and SRE", ["DevOps Engineer", "Site Reliability Engineer", "Ingeniero DevOps", "Platform Engineer", "Cloud Engineer"], 3000,
     ["AWS", "Kubernetes", "Terraform", "Docker", "GCP", "Azure", "Go", "Python"]),
    ("mobile", ["Mobile Developer", "Desarrollador Android", "iOS Developer", "Desenvolvedor Mobile"], 2500,
     ["Kotlin", "Swift", "Flutter", "React Native", "Java"]),
    ("QA", ["QA Engineer", "QA Automation", "Tester", "Analista QA"], 1900,
     ["Selenium", "Cypress", "JavaScript", "Python", "Java"]),
]
ROLE_WEIGHTS = [24, 14, 15, 11, 10, 10, 9, 7]

SENIORITY = [  # spellings, salary factor, weight
    (["Junior", "Jr", "Trainee"], 0.55, 18),
    (["Semi Senior", "Ssr", "Pleno", "Mid"], 1.0, 34),
    (["Senior", "Sr", "Sênior"], 1.45, 38),
    (["Lead", "Tech Lead", "Staff"], 1.9, 10),
]
REMOTE = [(["Fully remote", "Remoto", "100% remoto", "remote"], 45), (["Hybrid", "Híbrido"], 35), (["On-site", "Presencial"], 15), ([None], 5)]

COMPANY_A = ["Andes", "Pacífico", "Cóndor", "Puma", "Ceiba", "Jaguar", "Quetzal", "Araucaria", "Nazca", "Tayrona", "Patagonia", "Caribe", "Sierra", "Amazonia"]
COMPANY_B = ["Labs", "Pay", "Tech", "Logística", "Salud", "Seguros", "Data", "Commerce", "Cloud", "Fintech", "Media", "Retail"]
COMPANY_C = ["SpA", "S.A.", "Ltda.", "S.A.S.", "S.A. de C.V.", "Inc."]

START = date(2026, 9, 14)  # first day of the sample


def _rng(day, salt=""):
    seed = int(hashlib.sha256(f"{day.isoformat()}{salt}".encode()).hexdigest()[:12], 16)
    return random.Random(seed)


def _weighted(r, items, weights):
    return r.choices(items, weights=weights, k=1)[0]


def _company(r):
    return f"{r.choice(COMPANY_A)} {r.choice(COMPANY_B)} {r.choice(COMPANY_C)}"


def _skills(r, pool, week):
    picks = r.sample(pool, k=min(len(pool), r.randint(2, 5)))
    # Make a trend to find: AI skills grow week by week, jQuery fades.
    if r.random() < 0.04 + 0.012 * week:
        picks.append(r.choice(["LLM", "RAG", "GenAI"]))
    if "jQuery" in picks and r.random() < 0.06 * week:
        picks.remove("jQuery")
    return sorted(set(picks))


def postings_for(day):
    """All postings first published on `day`, plus reposts of earlier ones."""
    r = _rng(day)
    week = (day - START).days // 7
    base = 70 if day.weekday() < 5 else 18
    n = max(0, int(r.gauss(base + 1.5 * week, base * 0.12)))
    out = []
    for i in range(n):
        out.append(_posting(r, day, i, week))
    # Reposts: about 6% of postings from 3 to 20 days ago come back under a new id.
    for back in range(3, 21):
        earlier = day - timedelta(days=back)
        if earlier < START:
            continue
        r2 = _rng(earlier)
        week2 = (earlier - START).days // 7
        base2 = 70 if earlier.weekday() < 5 else 18
        n2 = max(0, int(r2.gauss(base2 + 1.5 * week2, base2 * 0.12)))
        rr = _rng(day, f"repost{back}")
        for i in range(n2):
            if rr.random() < 0.06 / 18:
                old = _posting(r2, earlier, i, week2, consume=False, index=i)
                old["source_id"] = f"{old['source_id']}-r{back}"
                old["published_at"] = _stamp(rr, day)
                out.append(old)
    return out


def _stamp(r, day):
    t = datetime(day.year, day.month, day.day, r.randint(8, 19), r.randint(0, 59), tzinfo=timezone(timedelta(hours=-3)))
    return t.isoformat()


_cache = {}


def _posting(r, day, i, week, consume=True, index=None):
    key = (day, i)
    if not consume and key in _cache:
        return dict(_cache[key])
    if not consume:
        # Rebuild the day's postings in order so the repost matches the original exactly.
        r = _rng(day)
        base = 70 if day.weekday() < 5 else 18
        n = max(0, int(r.gauss(base + 1.5 * week, base * 0.12)))
        for j in range(n):
            _cache[(day, j)] = _posting(r, day, j, week)
        return dict(_cache[key])
    code, _, spellings, cities, currency, factor = _weighted(r, COUNTRIES, [c[1] for c in COUNTRIES])
    family, titles, base_usd, pool = _weighted(r, ROLES, ROLE_WEIGHTS)
    sen_words, sen_factor, _ = _weighted(r, SENIORITY, [s[2] for s in SENIORITY])
    sen = r.choice(sen_words)
    title = r.choice(titles)
    if r.random() < 0.5:
        title = f"{sen} {title}"
    skills = _skills(r, pool, week)
    if r.random() < 0.3:
        title = f"{title} ({skills[0]})"
    if r.random() < 0.05:
        title = "  " + title.upper() + "  🚀"
    company = _company(r)
    mid = base_usd * factor * sen_factor * r.uniform(0.85, 1.15)
    salary = None
    if r.random() < 0.62:
        lo, hi = mid * r.uniform(0.82, 0.95), mid * r.uniform(1.05, 1.2)
        cur = currency if r.random() < 0.7 else "USD"
        period = "year" if r.random() < 0.12 else "month"
        mult = (12 if period == "year" else 1) * FX[cur]
        lo, hi = round(lo * mult, -1), round(hi * mult, -1)
        if r.random() < 0.03:
            lo, hi = hi, lo                      # swapped
        if r.random() < 0.01 and cur != "USD":
            cur = "USD"                          # local amount labeled as dollars
        salary = {"min": lo, "max": hi, "currency": cur, "period": period}
    if r.random() < 0.012:
        company = "" if r.random() < 0.5 else None
    remote = _weighted(r, [x[0] for x in REMOTE], [x[1] for x in REMOTE])
    sid = f"S-{day.strftime('%Y%m%d')}-{i:03d}"
    desc = (f"<p>Join <b>{company or 'our team'}</b> as {title.strip()}.</p>"
            f"<ul>{''.join(f'<li>{s}</li>' for s in skills)}</ul>")
    return {
        "source": "sample",
        "source_id": sid,
        "title": title,
        "company": company,
        "country": r.choice(spellings),
        "city": r.choice(cities),
        "remote": r.choice(remote),
        "seniority": sen if r.random() < 0.85 else None,
        "salary": salary,
        "tags": [s.lower() for s in skills],
        "description_html": desc,
        "published_at": _stamp(r, day),
        "url": f"https://example.invalid/jobs/{sid}",
    }
