-- Foreign key fact_complaint.sent_date_key -> dim_date.date_key: never NULL, always resolves.
SELECT count(*) AS failing_rows, 'fact_complaint.sent_date_key is NULL or has no dim_date row' AS detail
FROM marts.fact_complaint f
LEFT JOIN marts.dim_date d ON d.date_key = f.sent_date_key
WHERE f.sent_date_key IS NULL OR d.date_key IS NULL;
