-- Foreign key fact_complaint.product_issue_key -> dim_product_issue.product_issue_key: never NULL, always resolves.
SELECT count(*) AS failing_rows, 'fact_complaint.product_issue_key is NULL or has no dim_product_issue row' AS detail
FROM marts.fact_complaint f
LEFT JOIN marts.dim_product_issue d ON d.product_issue_key = f.product_issue_key
WHERE f.product_issue_key IS NULL OR d.product_issue_key IS NULL;
