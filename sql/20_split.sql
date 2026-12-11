-- Splits staging rows into three places, so every raw row is accounted for:
--   core.rejected  rows missing something the report needs
--   core.reposts   the same job seen again (same id, or same company, title and
--                  country within 30 days of the previous posting)
--   core.postings  everything else (built in 30_postings.sql from core.kept)
CREATE OR REPLACE TABLE core.rejected AS
SELECT posting_id, source, run_date, line,
    CASE
        WHEN posting_id IS NULL       THEN 'no source id'
        WHEN title IS NULL            THEN 'no title'
        WHEN company IS NULL          THEN 'no company'
        WHEN country_code IS NULL     THEN 'unknown country: ' || coalesce(country_raw, 'empty')
        WHEN published_date IS NULL   THEN 'no publication date'
    END AS reason
FROM staging.postings
WHERE posting_id IS NULL OR title IS NULL OR company IS NULL OR country_code IS NULL OR published_date IS NULL;

CREATE OR REPLACE TEMP TABLE valid AS
SELECT s.* FROM staging.postings s
WHERE NOT EXISTS (SELECT 1 FROM core.rejected r WHERE r.source = s.source AND r.run_date = s.run_date AND r.line = s.line);

CREATE OR REPLACE TEMP TABLE ordered AS
SELECT *,
    row_number() OVER (PARTITION BY posting_id ORDER BY run_date, line)                          AS id_seen,
    lower(company) || '|' || lower(title) || '|' || country_code                                 AS job_key
FROM valid;

CREATE OR REPLACE TEMP TABLE first_ids AS
SELECT *,
    lag(published_date) OVER (PARTITION BY job_key ORDER BY published_at, posting_id)            AS previous_date
FROM ordered WHERE id_seen = 1;

CREATE OR REPLACE TABLE core.reposts AS
SELECT posting_id, source, run_date, line, 'same id seen again' AS reason FROM ordered WHERE id_seen > 1
UNION ALL
SELECT posting_id, source, run_date, line,
       'same company, title and country ' || (published_date - previous_date) || ' day(s) after the previous posting'
FROM first_ids WHERE previous_date IS NOT NULL AND published_date - previous_date <= 30;

CREATE OR REPLACE TABLE core.kept AS
SELECT * FROM first_ids WHERE previous_date IS NULL OR published_date - previous_date > 30;
