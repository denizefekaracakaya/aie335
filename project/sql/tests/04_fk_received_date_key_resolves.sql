-- Foreign key fact_complaint.received_date_key -> dim_date.date_key: never NULL, always resolves.
SELECT count(*) AS failing_rows, 'fact_complaint.received_date_key is NULL or has no dim_date row' AS detail
FROM marts.fact_complaint f
LEFT JOIN marts.dim_date d ON d.date_key = f.received_date_key
WHERE f.received_date_key IS NULL OR d.date_key IS NULL;
