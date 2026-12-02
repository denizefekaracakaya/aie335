-- dim_date has no gaps and covers every received and sent date.
SELECT abs(count(*) - (date_diff('day', min(full_date), max(full_date)) + 1))
     + (SELECT count(*) FROM staging.stg_complaints s
        WHERE s.received_date < (SELECT min(full_date) FROM marts.dim_date)
           OR s.sent_to_company_date > (SELECT max(full_date) FROM marts.dim_date)) AS failing_rows,
       'dim_date has gaps or does not cover all complaint dates' AS detail
FROM marts.dim_date;
