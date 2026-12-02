-- Optional source fields: a NULL state maps to the 'Not provided' member (key 0) and nothing else does.
SELECT count(*) AS failing_rows, 'state NULL/non-NULL mapped to the wrong geography member' AS detail
FROM marts.fact_complaint f JOIN staging.stg_complaints s USING (complaint_id)
WHERE (s.state_code IS NULL) <> (f.geography_key = 0);
