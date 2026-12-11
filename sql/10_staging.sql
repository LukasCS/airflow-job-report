-- staging.postings: one row per raw row, with every field parsed and cleaned.
-- Nothing is dropped here; rows that cannot be used are separated in 20_split.sql.
CREATE OR REPLACE TABLE staging.postings AS
WITH src AS (
    SELECT
        r.run_date,
        r.source,
        r.line,
        r.source || ':' || (r.payload ->> 'source_id')                                   AS posting_id,
        nullif(trim(regexp_replace(regexp_replace(r.payload ->> 'title',
            '[^\p{L}\p{N}\s()./#+&,-]', '', 'g'), '\s+', ' ', 'g')), '')               AS title,
        nullif(trim(r.payload ->> 'company'), '')                                         AS company,
        lower(trim(r.payload ->> 'country'))                                              AS country_raw,
        nullif(trim(r.payload ->> 'city'), '')                                            AS city,
        lower(trim(r.payload ->> 'remote'))                                               AS remote_raw,
        lower(trim(r.payload ->> 'seniority'))                                            AS seniority_raw,
        try_cast(r.payload -> 'salary' ->> 'min' AS DOUBLE)                               AS salary_a,
        try_cast(r.payload -> 'salary' ->> 'max' AS DOUBLE)                               AS salary_b,
        upper(r.payload -> 'salary' ->> 'currency')                                       AS salary_currency,
        coalesce(lower(r.payload -> 'salary' ->> 'period'), 'month')                      AS salary_period,
        coalesce(from_json(r.payload -> 'tags', '["VARCHAR"]'), [])                       AS tags,
        trim(regexp_replace(regexp_replace(coalesce(r.payload ->> 'description_html', ''),
            '<[^>]+>', ' ', 'g'), '\s+', ' ', 'g'))                                        AS description,
        try_cast(r.payload ->> 'published_at' AS TIMESTAMPTZ)                             AS published_at,
        try_cast(substr(r.payload ->> 'published_at', 1, 10) AS DATE)                     AS published_date,
        r.payload ->> 'url'                                                               AS url
    FROM raw.postings r
),
seniority_word AS (
    SELECT *,
        coalesce(seniority_raw, regexp_extract(lower(title),
            '\b(semi senior|semi-senior|tech lead|junior|jr|trainee|ssr|pleno|mid|senior|sr|sênior|lead|staff|principal)\b', 1)) AS seniority_word
    FROM src
),
salary AS (
    SELECT s.*,
        fx.units_per_usd::DOUBLE                                                          AS units_per_usd,
        CASE WHEN s.salary_period = 'year' THEN 12 ELSE 1 END                             AS months
    FROM seniority_word s
    LEFT JOIN seeds.fx_rates fx ON fx.currency = s.salary_currency
)
SELECT
    s.posting_id,
    s.source,
    s.run_date,
    s.line,
    s.title,
    s.company,
    ca.country_code,
    s.country_raw,
    s.city,
    coalesce(ra.remote, 'unknown')                                                        AS remote,
    coalesce(sa.seniority, 'unknown')                                                     AS seniority,
    (SELECT arg_min(rp.role_family, rp.priority::INTEGER)
       FROM seeds.role_patterns rp WHERE regexp_matches(s.title, rp.pattern))            AS role_family,
    least(s.salary_a, s.salary_b) / s.units_per_usd / s.months                           AS salary_min_usd,
    greatest(s.salary_a, s.salary_b) / s.units_per_usd / s.months                        AS salary_max_usd,
    s.salary_a > s.salary_b                                                               AS salary_was_swapped,
    s.salary_a IS NOT NULL AND s.units_per_usd IS NULL                                    AS salary_unknown_currency,
    s.salary_currency,
    s.salary_period,
    s.tags,
    s.description,
    s.published_at,
    s.published_date,
    s.url
FROM salary s
LEFT JOIN seeds.country_aliases   ca ON ca.alias = s.country_raw
LEFT JOIN seeds.remote_aliases    ra ON ra.alias = s.remote_raw
LEFT JOIN seeds.seniority_aliases sa ON sa.alias = s.seniority_word;
