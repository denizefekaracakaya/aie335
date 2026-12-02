-- dim_product_issue: surrogate key unique and not NULL; business key unique.
SELECT (count(*) - count(DISTINCT product_issue_key)) + count(*) FILTER (WHERE product_issue_key IS NULL)
     + (count(*) - (SELECT count(*) FROM (SELECT DISTINCT product, sub_product, issue, sub_issue FROM marts.dim_product_issue))) AS failing_rows,
       'duplicate/NULL product_issue_key or duplicate business key (product, sub_product, issue, sub_issue) in dim_product_issue' AS detail
FROM marts.dim_product_issue;
