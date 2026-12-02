-- Every fraud-indicator rule matches at least one issue combination (detects taxonomy drift).
SELECT count(*) AS failing_rows, 'fraud indicator rules that match no source issue/sub-issue' AS detail
FROM marts.ref_fraud_indicator_rules r
WHERE NOT EXISTS (SELECT 1 FROM marts.dim_product_issue p WHERE p.matched_rule_priority = r.rule_priority);
