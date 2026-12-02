-- marts.dim_product_issue
-- Grain        : one row per distinct (product, sub_product, issue, sub_issue) combination that
--                occurs in the data. The CFPB taxonomy is hierarchical (issues depend on the
--                product), so the four levels form one dimension instead of four.
-- Business key : (product, sub_product, issue, sub_issue); sub_issue may be NULL ("no sub-issue"
--                is a real value of the taxonomy, not missing data), so joins use IS NOT DISTINCT FROM.
-- Primary key  : product_issue_key, row_number() over the sorted business key (deterministic).
-- Derived      : fraud_indicator_category / is_fraud_related from marts.ref_fraud_indicator_rules
--                (an indicator of the complaint topic, not a confirmed-fraud label).
-- SCD          : Type 1, rebuilt from the current snapshot.
CREATE OR REPLACE TABLE marts.dim_product_issue AS
WITH combos AS (
    SELECT DISTINCT product, sub_product, issue, sub_issue FROM staging.stg_complaints
), matched AS (
    SELECT
        c.*,
        r.rule_priority,
        r.fraud_indicator_category,
        r.is_fraud_related,
        row_number() OVER (
            PARTITION BY c.product, c.sub_product, c.issue, c.sub_issue
            ORDER BY r.rule_priority NULLS LAST
        ) AS rn
    FROM combos c
    LEFT JOIN marts.ref_fraud_indicator_rules r
        ON c.issue = r.match_issue
       AND (r.match_sub_issue IS NULL OR c.sub_issue = r.match_sub_issue)
)
SELECT
    CAST(row_number() OVER (ORDER BY product, sub_product, issue, sub_issue NULLS FIRST) AS INTEGER)
                                                              AS product_issue_key,
    product,
    sub_product,
    issue,
    sub_issue,
    coalesce(fraud_indicator_category, 'Other / not fraud-related') AS fraud_indicator_category,
    coalesce(is_fraud_related, FALSE)                         AS is_fraud_related,
    rule_priority                                             AS matched_rule_priority
FROM matched
WHERE rn = 1
ORDER BY product_issue_key;
