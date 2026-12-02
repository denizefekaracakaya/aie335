-- Every staged complaint appears exactly once in the fact, and nothing else does.
SELECT (SELECT count(*) FROM staging.stg_complaints s
        WHERE NOT EXISTS (SELECT 1 FROM marts.fact_complaint f WHERE f.complaint_id = s.complaint_id))
     + (SELECT count(*) FROM marts.fact_complaint f
        WHERE NOT EXISTS (SELECT 1 FROM staging.stg_complaints s WHERE s.complaint_id = f.complaint_id))
     + abs((SELECT count(*) FROM marts.fact_complaint) - (SELECT count(*) FROM staging.stg_complaints)) AS failing_rows,
       'complaints missing from / extra in fact_complaint compared with staging' AS detail;
