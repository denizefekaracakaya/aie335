-- Q2  Company and geographic hotspots of fraud-related COMPLAINTS
-- Stakeholder : Bank Fraud Operations Analyst
-- Question    : Which companies and regions receive the most fraud-related complaints, and how are
--               these volumes changing?
-- Reads       : marts.fact_complaint, marts.dim_date, marts.dim_product_issue, marts.dim_company,
--               marts.dim_geography
-- Grain (out) : one row per entity (company or state), top N per entity type by fraud-related
--               complaints over the whole period
-- Notes       : * "Fraud-related" = dim_product_issue.is_fraud_related (topic indicator, not proof).
--               * Change compares the LATEST COMPLETE month with the previous month. A month is
--                 complete when it ended at least 15 days before the newest received complaint
--                 (CFPB publication lag), so a half-published month is never compared.
--               * Small-sample guard: entities need >= min_complaints complaints in the period to be
--                 ranked, and a growth rate is shown only if the previous month had >= 20 fraud-related
--                 complaints (otherwise NULL).
--               * Complaints without a state appear as the 'Not provided' geography member; volumes
--                 reflect customer base size too (no per-capita or per-account normalisation exists).
-- Optional    : SET VARIABLE min_complaints = 100; SET VARIABLE top_n = 10;
WITH last_day AS (
    SELECT max(d.full_date) AS last_received
    FROM marts.fact_complaint f JOIN marts.dim_date d ON d.date_key = f.received_date_key
), months AS (
    SELECT max(d.month_start_date) AS latest_complete
    FROM marts.dim_date d, last_day l
    WHERE last_day(d.month_start_date) + INTERVAL 15 DAY <= l.last_received
), base AS (
    SELECT f.complaint_count, p.is_fraud_related, d.month_start_date AS month,
           c.company_name,
           g.state_name || CASE WHEN g.state_code IS NULL THEN '' ELSE ' (' || g.state_code || ')' END AS state_label,
           g.census_region
    FROM marts.fact_complaint f
    JOIN marts.dim_date d          ON d.date_key = f.received_date_key
    JOIN marts.dim_product_issue p ON p.product_issue_key = f.product_issue_key
    JOIN marts.dim_company c       ON c.company_key = f.company_key
    JOIN marts.dim_geography g     ON g.geography_key = f.geography_key
), entities AS (
    SELECT 'company' AS entity_type, company_name AS entity, NULL AS census_region, b.*
    FROM base b
    UNION ALL
    SELECT 'state', state_label, census_region, b.* FROM base b
), agg AS (
    SELECT
        e.entity_type,
        e.entity,
        any_value(e.census_region)                                                      AS census_region,
        sum(e.complaint_count)                                                          AS all_complaints,
        sum(e.complaint_count) FILTER (WHERE e.is_fraud_related)                        AS fraud_related_complaints,
        sum(e.complaint_count) FILTER (WHERE e.is_fraud_related AND e.month = m.latest_complete)
                                                                                        AS latest_month_fraud,
        sum(e.complaint_count) FILTER (WHERE e.is_fraud_related
                                         AND e.month = m.latest_complete - INTERVAL 1 MONTH)
                                                                                        AS previous_month_fraud,
        any_value(strftime(m.latest_complete, '%Y-%m'))                                 AS latest_complete_month
    FROM entities e CROSS JOIN months m
    GROUP BY e.entity_type, e.entity
), ranked AS (
    SELECT *,
           rank() OVER (PARTITION BY entity_type ORDER BY fraud_related_complaints DESC, entity) AS rank_in_type
    FROM agg
    WHERE all_complaints >= coalesce(getvariable('min_complaints'), 100)
)
SELECT
    entity_type,
    rank_in_type,
    entity,
    census_region,
    all_complaints,
    coalesce(fraud_related_complaints, 0)                                               AS fraud_related_complaints,
    round(100.0 * coalesce(fraud_related_complaints, 0) / all_complaints, 1)            AS fraud_related_share_pct,
    latest_complete_month,
    coalesce(latest_month_fraud, 0)                                                     AS latest_month_fraud,
    coalesce(previous_month_fraud, 0)                                                   AS previous_month_fraud,
    CASE WHEN coalesce(previous_month_fraud, 0) >= 20
         THEN round(100.0 * (coalesce(latest_month_fraud, 0) - previous_month_fraud) / previous_month_fraud, 1)
    END                                                                                 AS mom_change_pct
FROM ranked
WHERE rank_in_type <= coalesce(getvariable('top_n'), 10)
ORDER BY entity_type, rank_in_type;
