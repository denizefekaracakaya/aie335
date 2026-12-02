-- dim_company: surrogate key unique and not NULL; business key unique.
SELECT (count(*) - count(DISTINCT company_key)) + count(*) FILTER (WHERE company_key IS NULL)
     + (count(*) - (SELECT count(*) FROM (SELECT DISTINCT company_name FROM marts.dim_company))) AS failing_rows,
       'duplicate/NULL company_key or duplicate business key (company_name) in dim_company' AS detail
FROM marts.dim_company;
