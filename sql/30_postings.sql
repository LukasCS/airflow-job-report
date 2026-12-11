-- core.postings: one row per distinct job, with salary in US dollars per month.
-- A salary outside 150 to 40,000 USD per month is treated as an input error and
-- left out (salary_dropped = true), but the posting itself is kept.
CREATE OR REPLACE TABLE core.postings AS
WITH s AS (
    SELECT *,
        salary_min_usd IS NOT NULL AND (salary_min_usd < 150 OR salary_max_usd > 40000) AS implausible
    FROM core.kept
)
SELECT
    posting_id, source, run_date, published_at, published_date,
    date_trunc('week', published_date)::DATE                                  AS week_start,
    title, company, country_code, city, remote, seniority,
    coalesce(role_family, 'other')                                            AS role_family,
    CASE WHEN implausible THEN NULL ELSE round(salary_min_usd, 0) END         AS salary_min_usd,
    CASE WHEN implausible THEN NULL ELSE round(salary_max_usd, 0) END         AS salary_max_usd,
    CASE WHEN implausible THEN NULL ELSE round((salary_min_usd + salary_max_usd) / 2, 0) END AS salary_mid_usd,
    salary_currency, salary_period,
    coalesce(salary_was_swapped, false)                                       AS salary_was_swapped,
    implausible OR salary_unknown_currency                                    AS salary_dropped,
    tags, description, url
FROM s;

-- core.posting_skills: which known skills each posting asks for, found in its
-- tags, title or description.
CREATE OR REPLACE TABLE core.posting_skills AS
SELECT DISTINCT p.posting_id, k.skill, k.category
FROM core.postings p
JOIN seeds.skills k
  ON regexp_matches(p.title || ' ' || array_to_string(p.tags, ' ') || ' ' || p.description, k.pattern);
