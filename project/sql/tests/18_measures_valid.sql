-- complaint_count is 1; days_to_company is never negative or NULL.
SELECT count(*) AS failing_rows, 'invalid measure values in fact_complaint' AS detail
FROM marts.fact_complaint
WHERE complaint_count <> 1 OR days_to_company IS NULL OR days_to_company < 0;
