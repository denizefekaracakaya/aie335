-- Q1  Monthly trend of fraud-related and unauthorized-transaction COMPLAINTS by financial product
-- Stakeholder : Bank Fraud Operations Analyst
-- Question    : How do fraud-related and unauthorized-transaction complaints evolve over time across
--               financial products?
-- Reads       : marts.fact_complaint, marts.dim_date (received date), marts.dim_product_issue
-- Grain (out) : one row per received month x product x fraud-indicator category
--               (categories other than 'Other / not fraud-related'; those still count in the totals)
-- Notes       : * These are consumer complaints, not confirmed fraud. The category is a rule-based
--                 indicator of the complaint topic (marts.ref_fraud_indicator_rules).
--               * CFPB publishes complaints up to 15 days after receipt, so the newest month is
--                 incomplete; `month_status` marks months that may still grow.
--               * Every month x product x category cell is generated (zero-filled), so LAG() always
--                 compares with the true previous calendar month. mom_change_pct is NULL when the
--                 previous month had fewer than 20 complaints (small numbers give misleading rates).
-- Optional    : SET VARIABLE q1_from_month = DATE '2026-06-01';  (default: all months)
WITH fact AS (
    SELECT d.month_start_date AS month, p.product, p.fraud_indicator_category, p.is_fraud_related,
           f.complaint_count
    FROM marts.fact_complaint f
    JOIN marts.dim_date d          ON d.date_key = f.received_date_key
    JOIN marts.dim_product_issue p ON p.product_issue_key = f.product_issue_key
    WHERE d.month_start_date >= coalesce(getvariable('q1_from_month'), DATE '1900-01-01')
), last_day AS (
    SELECT max(d.full_date) AS last_received
    FROM marts.fact_complaint f JOIN marts.dim_date d ON d.date_key = f.received_date_key
), grid AS (                                  -- all months x all (product, category) pairs
    SELECT m.month, pc.product, pc.fraud_indicator_category, pc.is_fraud_related
    FROM (SELECT DISTINCT month FROM fact) m
    CROSS JOIN (SELECT DISTINCT product, fraud_indicator_category, is_fraud_related FROM fact
                WHERE fraud_indicator_category <> 'Other / not fraud-related') pc
), counts AS (
    SELECT month, product, fraud_indicator_category, sum(complaint_count) AS complaints
    FROM fact GROUP BY ALL
), product_totals AS (
    SELECT month, product, sum(complaint_count) AS product_complaints
    FROM fact GROUP BY ALL
), series AS (
    SELECT g.month, g.product, g.fraud_indicator_category, g.is_fraud_related,
           coalesce(c.complaints, 0)          AS complaints,
           coalesce(t.product_complaints, 0)  AS product_complaints
    FROM grid g
    LEFT JOIN counts c         USING (month, product, fraud_indicator_category)
    LEFT JOIN product_totals t USING (month, product)
)
SELECT
    strftime(s.month, '%Y-%m')                                             AS received_month,
    s.product,
    s.fraud_indicator_category,
    s.is_fraud_related,
    s.complaints,
    s.product_complaints,
    round(100.0 * s.complaints / nullif(s.product_complaints, 0), 1)      AS share_of_product_pct,
    lag(s.complaints) OVER w                                               AS prev_month_complaints,
    CASE WHEN lag(s.complaints) OVER w >= 20                               -- small-sample guard
         THEN round(100.0 * (s.complaints - lag(s.complaints) OVER w) / lag(s.complaints) OVER w, 1)
    END                                                                    AS mom_change_pct,
    CASE WHEN last_day(s.month) + INTERVAL 15 DAY <= l.last_received
         THEN 'complete' ELSE 'incomplete (publication lag)' END          AS month_status
FROM series s CROSS JOIN last_day l
WINDOW w AS (PARTITION BY s.product, s.fraud_indicator_category ORDER BY s.month)
ORDER BY s.product, s.fraud_indicator_category, s.month;
