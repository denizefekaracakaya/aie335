-- marts.dim_date
-- Grain        : one row per calendar day (UTC), continuous from the earliest to the latest
--                received / sent-to-company date, so trend charts have no missing days.
-- Primary key  : date_key INTEGER = YYYYMMDD (a deterministic "smart" key; also the business key).
-- Role-playing : fact_complaint.received_date_key and fact_complaint.sent_date_key both use it.
CREATE OR REPLACE TABLE marts.dim_date AS
WITH bounds AS (
    SELECT least(min(received_date), min(sent_to_company_date))    AS lo,
           greatest(max(received_date), max(sent_to_company_date)) AS hi
    FROM staging.stg_complaints
), days AS (
    SELECT CAST(d.range AS DATE) AS full_date
    FROM bounds, range(CAST(bounds.lo AS TIMESTAMP), CAST(bounds.hi AS TIMESTAMP) + INTERVAL 1 DAY, INTERVAL 1 DAY) AS d
)
SELECT
    CAST(strftime(full_date, '%Y%m%d') AS INTEGER) AS date_key,
    full_date,
    year(full_date)                                AS year,
    quarter(full_date)                             AS quarter,
    month(full_date)                               AS month,
    monthname(full_date)                           AS month_name,
    strftime(full_date, '%Y-%m')                   AS year_month,
    CAST(date_trunc('month', full_date) AS DATE)   AS month_start_date,
    weekofyear(full_date)                          AS iso_week,
    isodow(full_date)                              AS iso_day_of_week,
    dayname(full_date)                             AS day_name,
    isodow(full_date) IN (6, 7)                    AS is_weekend
FROM days
ORDER BY full_date;
