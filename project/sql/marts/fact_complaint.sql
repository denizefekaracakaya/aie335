-- marts.fact_complaint
-- Grain        : ONE ROW PER CFPB COMPLAINT (complaint_id). Never aggregated, never duplicated.
-- Primary key  : complaint_id (source business key; degenerate dimension).
-- Foreign keys : received_date_key, sent_date_key -> dim_date.date_key
--                company_key                      -> dim_company.company_key
--                product_issue_key                -> dim_product_issue.product_issue_key
--                geography_key                    -> dim_geography.geography_key (0 = not provided)
-- Degenerate   : company_response, submitted_via (low-cardinality, kept on the fact).
-- Measures     : complaint_count (always 1, additive), days_to_company (CFPB received -> sent to the
--                company; the source has NO company-response date, so company response time cannot
--                be measured), and boolean flags derived 1:1 from source values.
-- Not included : money amounts and fraud outcomes; the source has neither. A relief outcome says how
--                the company closed the complaint, not that fraud occurred.
CREATE OR REPLACE TABLE marts.fact_complaint AS
SELECT
    s.complaint_id,
    CAST(strftime(s.received_date, '%Y%m%d') AS INTEGER)        AS received_date_key,
    CAST(strftime(s.sent_to_company_date, '%Y%m%d') AS INTEGER)  AS sent_date_key,
    c.company_key,
    p.product_issue_key,
    g.geography_key,
    s.company_response,
    s.submitted_via,
    s.received_month,
    1                                                            AS complaint_count,
    date_diff('day', s.received_date, s.sent_to_company_date)   AS days_to_company,
    s.is_timely_response,
    (s.company_response = 'In progress')                         AS is_in_progress,
    (s.company_response = 'Closed with monetary relief')         AS has_monetary_relief,
    (s.company_response IN ('Closed with monetary relief',
                            'Closed with non-monetary relief'))  AS has_any_relief
FROM staging.stg_complaints s
LEFT JOIN marts.dim_company c
       ON c.company_name = s.company_name
LEFT JOIN marts.dim_product_issue p
       ON p.product = s.product
      AND p.sub_product IS NOT DISTINCT FROM s.sub_product
      AND p.issue = s.issue
      AND p.sub_issue IS NOT DISTINCT FROM s.sub_issue
LEFT JOIN marts.dim_geography g
       ON g.state_code IS NOT DISTINCT FROM s.state_code
ORDER BY s.received_at, s.complaint_id;
