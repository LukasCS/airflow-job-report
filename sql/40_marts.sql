-- Weekly tables the report reads. Weeks start on Monday.
CREATE OR REPLACE TABLE mart.weekly_overview AS
SELECT
    week_start,
    count(*)                                                        AS postings,
    count(DISTINCT company)                                         AS companies,
    count(salary_mid_usd)                                           AS with_salary,
    round(avg(CASE WHEN remote = 'remote' THEN 1 ELSE 0 END), 4)    AS remote_share,
    median(salary_mid_usd)                                          AS median_salary_usd
FROM core.postings
GROUP BY week_start;

CREATE OR REPLACE TABLE mart.weekly_country AS
SELECT
    p.week_start, p.country_code, c.country_name,
    count(*)                                                        AS postings,
    count(*) FILTER (WHERE p.remote = 'remote')                     AS remote_postings,
    median(p.salary_mid_usd)                                        AS median_salary_usd
FROM core.postings p
JOIN seeds.countries c USING (country_code)
GROUP BY ALL;

CREATE OR REPLACE TABLE mart.weekly_skill AS
SELECT
    p.week_start, s.skill, s.category,
    count(*)                                                        AS postings,
    round(count(*) / any_value(o.postings), 4)                      AS share
FROM core.posting_skills s
JOIN core.postings p USING (posting_id)
JOIN mart.weekly_overview o USING (week_start)
GROUP BY p.week_start, s.skill, s.category;

CREATE OR REPLACE TABLE mart.weekly_salary AS
SELECT
    week_start, role_family, seniority,
    count(salary_mid_usd)                                           AS with_salary,
    quantile_cont(salary_mid_usd, 0.25)                             AS p25_usd,
    median(salary_mid_usd)                                          AS median_usd,
    quantile_cont(salary_mid_usd, 0.75)                             AS p75_usd
FROM core.postings
WHERE salary_mid_usd IS NOT NULL
GROUP BY ALL;
