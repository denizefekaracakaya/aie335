-- Fact grain: complaint_id is unique and never NULL.
SELECT (count(*) - count(DISTINCT complaint_id)) + count(*) FILTER (WHERE complaint_id IS NULL) AS failing_rows,
       'duplicate or NULL complaint_id rows in fact_complaint' AS detail
FROM marts.fact_complaint;
