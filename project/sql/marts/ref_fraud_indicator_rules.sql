-- marts.ref_fraud_indicator_rules
-- Transparent, rule-based mapping from the consumer-selected CFPB issue / sub-issue to a
-- fraud-indicator category. It is an INDICATOR of what the consumer complained about, NOT a
-- confirmed-fraud label: the CFPB does not verify complaints and publishes no fraud outcome.
-- Rules match exact source values (verified against the 2026-12-01 snapshot); a NULL
-- match_sub_issue means "any sub-issue". The lowest rule_priority wins.
-- A model test fails if a rule stops matching any source value (source taxonomy drift).
CREATE OR REPLACE TABLE marts.ref_fraud_indicator_rules AS
SELECT * FROM (VALUES
    (1, 'Fraud or scam', NULL,
        'Fraud or scam', TRUE),
    (2, 'Unauthorized transactions or other transaction problem', NULL,
        'Unauthorized transaction', TRUE),
    (3, 'Problem with a lender or other company charging your account', 'Transaction was not authorized',
        'Unauthorized transaction', TRUE),
    (4, 'Problem with a purchase shown on your statement', 'Card was charged for something you did not purchase with the card',
        'Unauthorized transaction', TRUE),
    (5, 'Problem with fraud alerts or security freezes', NULL,
        'Identity theft or account security', TRUE),
    (6, 'Improper use of your report', 'Credit inquiries on your report that you don''t recognize',
        'Identity theft or account security', TRUE),
    (7, 'Problem with a purchase shown on your statement', 'Credit card company isn''t resolving a dispute about a purchase on your statement',
        'Purchase dispute', FALSE)
) AS t(rule_priority, match_issue, match_sub_issue, fraud_indicator_category, is_fraud_related);
