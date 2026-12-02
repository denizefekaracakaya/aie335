-- Foreign key fact_complaint.company_key -> dim_company.company_key: never NULL, always resolves.
SELECT count(*) AS failing_rows, 'fact_complaint.company_key is NULL or has no dim_company row' AS detail
FROM marts.fact_complaint f
LEFT JOIN marts.dim_company d ON d.company_key = f.company_key
WHERE f.company_key IS NULL OR d.company_key IS NULL;
