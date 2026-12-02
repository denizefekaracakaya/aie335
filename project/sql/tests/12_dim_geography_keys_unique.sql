-- dim_geography: surrogate key unique and not NULL; business key unique.
SELECT (count(*) - count(DISTINCT geography_key)) + count(*) FILTER (WHERE geography_key IS NULL)
     + (count(*) - (SELECT count(*) FROM (SELECT DISTINCT state_code FROM marts.dim_geography))) AS failing_rows,
       'duplicate/NULL geography_key or duplicate business key (state_code) in dim_geography' AS detail
FROM marts.dim_geography;
