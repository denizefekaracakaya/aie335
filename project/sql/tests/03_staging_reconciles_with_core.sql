-- The modelled data is the published Parquet export of the CURRENT core.complaints
-- (run `cfpb-pipeline export` after every load). Compares ids and content hashes both ways.
SELECT (SELECT count(*) FROM staging.stg_complaints s LEFT JOIN core.complaints c USING (complaint_id)
        WHERE c.content_hash IS DISTINCT FROM s.content_hash)
     + (SELECT count(*) FROM core.complaints c
        WHERE NOT EXISTS (SELECT 1 FROM staging.stg_complaints s WHERE s.complaint_id = c.complaint_id)) AS failing_rows,
       'staging (Parquet export) differs from core.complaints - export is stale' AS detail;
