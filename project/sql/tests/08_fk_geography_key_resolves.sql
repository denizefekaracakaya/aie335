-- Foreign key fact_complaint.geography_key -> dim_geography.geography_key: never NULL, always resolves.
SELECT count(*) AS failing_rows, 'fact_complaint.geography_key is NULL or has no dim_geography row' AS detail
FROM marts.fact_complaint f
LEFT JOIN marts.dim_geography d ON d.geography_key = f.geography_key
WHERE f.geography_key IS NULL OR d.geography_key IS NULL;
