-- Q3  Company response behaviour and timely-response rates by complaint category
-- Stakeholder : Bank Fraud Operations Analyst
-- Question    : How do company responses and timely-response rates differ across complaint
--               categories (fraud indicator) and products?
-- Reads       : marts.fact_complaint, marts.dim_product_issue
-- Grain (out) : GROUPING SETS: category x product, category subtotal, grand total
-- Notes       : * company_response is how the company CLOSED the complaint as reported to the CFPB;
--                 "monetary relief" does not mean fraud was confirmed, and the AMOUNT is not published.
--               * relief rates use closed complaints only (In progress excluded from the denominator).
--               * days_to_company = days from CFPB receipt to referral to the company. It is NOT the
--                 company's resolution time: the source has no company-response date.
SELECT
    coalesce(p.fraud_indicator_category, 'ALL CATEGORIES')                         AS fraud_indicator_category,
    CASE WHEN grouping(p.product) = 1 THEN 'ALL PRODUCTS' ELSE p.product END         AS product,
    sum(f.complaint_count)                                                          AS complaints,
    count(*) FILTER (WHERE f.company_response = 'Closed with explanation')         AS closed_with_explanation,
    count(*) FILTER (WHERE f.company_response = 'Closed with monetary relief')     AS closed_with_monetary_relief,
    count(*) FILTER (WHERE f.company_response = 'Closed with non-monetary relief') AS closed_with_non_monetary_relief,
    count(*) FILTER (WHERE f.company_response = 'In progress')                     AS in_progress,
    count(*) FILTER (WHERE f.company_response = 'Untimely response')               AS untimely_response,
    round(100.0 * count(*) FILTER (WHERE f.has_monetary_relief)
          / nullif(count(*) FILTER (WHERE NOT f.is_in_progress), 0), 1)            AS monetary_relief_rate_pct,
    round(100.0 * count(*) FILTER (WHERE f.has_any_relief)
          / nullif(count(*) FILTER (WHERE NOT f.is_in_progress), 0), 1)            AS any_relief_rate_pct,
    round(100.0 * count(*) FILTER (WHERE f.is_timely_response) / count(*), 1)      AS timely_response_rate_pct,
    round(avg(f.days_to_company), 2)                                               AS avg_days_received_to_company,
    quantile_disc(f.days_to_company, 0.9)                                          AS p90_days_received_to_company
FROM marts.fact_complaint f
JOIN marts.dim_product_issue p ON p.product_issue_key = f.product_issue_key
GROUP BY GROUPING SETS ((p.fraud_indicator_category, p.product), (p.fraud_indicator_category), ())
ORDER BY grouping(p.fraud_indicator_category), p.fraud_indicator_category, grouping(p.product), complaints DESC;
