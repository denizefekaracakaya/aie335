-- dim_date: surrogate key unique and not NULL; business key unique.
SELECT (count(*) - count(DISTINCT date_key)) + count(*) FILTER (WHERE date_key IS NULL)
     + (count(*) - (SELECT count(*) FROM (SELECT DISTINCT full_date FROM marts.dim_date))) AS failing_rows,
       'duplicate/NULL date_key or duplicate business key (full_date) in dim_date' AS detail
FROM marts.dim_date;
