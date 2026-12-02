-- marts.dim_company
-- Grain        : one row per company name as published by the CFPB.
-- Business key : company_name (the source has no company identifier; the CFPB publishes one
--                normalised legal-entity name per company, e.g. "JPMORGAN CHASE & CO.").
-- Primary key  : company_key, assigned by row_number() over the sorted names: deterministic for a
--                given dataset. Keys are rebuilt together with the fact table on every build,
--                so they are always consistent but are NOT stable identifiers across builds.
-- SCD          : Type 1 (current name only). The source publishes each complaint with the current
--                name; history of renames is not available, so Type 2 would have nothing to track.
CREATE OR REPLACE TABLE marts.dim_company AS
SELECT
    CAST(row_number() OVER (ORDER BY company_name) AS INTEGER) AS company_key,
    company_name
FROM (SELECT DISTINCT company_name FROM staging.stg_complaints WHERE company_name IS NOT NULL)
ORDER BY company_key;
