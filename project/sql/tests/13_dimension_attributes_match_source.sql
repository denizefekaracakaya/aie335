-- Joining the fact back to its dimensions reproduces every source attribute exactly.
SELECT count(*) AS failing_rows, 'fact rows whose dimension attributes differ from staging' AS detail
FROM marts.fact_complaint f
JOIN staging.stg_complaints s USING (complaint_id)
JOIN marts.dim_date dr ON dr.date_key = f.received_date_key
JOIN marts.dim_date ds ON ds.date_key = f.sent_date_key
JOIN marts.dim_company c ON c.company_key = f.company_key
JOIN marts.dim_product_issue p ON p.product_issue_key = f.product_issue_key
JOIN marts.dim_geography g ON g.geography_key = f.geography_key
WHERE dr.full_date <> s.received_date
   OR ds.full_date <> s.sent_to_company_date
   OR c.company_name <> s.company_name
   OR p.product <> s.product
   OR p.sub_product IS DISTINCT FROM s.sub_product
   OR p.issue <> s.issue
   OR p.sub_issue IS DISTINCT FROM s.sub_issue
   OR g.state_code IS DISTINCT FROM s.state_code
   OR f.company_response IS DISTINCT FROM s.company_response
   OR f.is_timely_response IS DISTINCT FROM s.is_timely_response;
