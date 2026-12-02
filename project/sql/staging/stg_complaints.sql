-- staging.stg_complaints
-- Source : the PUBLISHED Parquet export (data/parquet/complaints/CURRENT), path passed in by the
--          model runner as the DuckDB variable `parquet_glob`.
-- Grain  : one row per CFPB complaint (complaint_id).
-- Logic  : typing and renaming only. No filtering, no business rules (those live in the marts).
--          Source values are kept unchanged; derived columns are named so they cannot be mistaken
--          for source fields. Materialised as a table so no file path is stored in the database.
CREATE OR REPLACE TABLE staging.stg_complaints AS
SELECT
    complaint_id,                                              -- source business key
    date_received                         AS received_at,      -- source, UTC
    CAST(date_received AS DATE)           AS received_date,    -- derived (UTC calendar day)
    date_sent_to_company                  AS sent_to_company_at,
    CAST(date_sent_to_company AS DATE)    AS sent_to_company_date,
    product,
    sub_product,
    issue,
    sub_issue,                                                  -- may be NULL in the source
    company                               AS company_name,
    state                                 AS state_code,        -- may be NULL in the source
    company_response,
    timely                                AS timely_raw,        -- source "Yes" / "No"
    (timely = 'Yes')                      AS is_timely_response,-- derived boolean
    submitted_via,
    CAST(received_month AS VARCHAR)       AS received_month,    -- hive partition (YYYY-MM)
    content_hash                                                -- lineage: hash of the source fields
FROM read_parquet(getvariable('parquet_glob'), hive_partitioning = true);
