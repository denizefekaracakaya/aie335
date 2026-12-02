# Analytical Queries (R9) — results and EXPLAIN

Run on 2026-12-02 against the real star schema (234,917 complaints received 2025-12-01 …
2026-11-30; `warehouse/cfpb.duckdb`, DuckDB 1.5.5). Full outputs:
`docs/evidence/query_outputs_20261202.txt`; plans: `docs/evidence/explain_q3_and_parquet_20261202.txt`.

**Read these as complaint statistics, not fraud statistics.** The CFPB data are consumer
complaints; `fraud_indicator_category` is a rule-based indicator of the topic the consumer
chose, not a confirmed-fraud label. Volumes also reflect each company's customer base; the source
offers no per-account normalisation. The CFPB says its data are not a statistical sample of
consumer experiences.

Run any query: `cfpb-pipeline query 01` (`02`, `03`); plan: `cfpb-pipeline query 03 --explain [--analyze]`;
reconciliation: `cfpb-pipeline validate-analytics` (11 checks, exit 1 on any mismatch).

## Q1 — `queries/01_monthly_fraud_complaint_trends.sql`
*How do fraud-related and unauthorized-transaction complaints evolve over time across products?*

Output grain: received month × product × fraud-indicator category (84 rows), zero-filled so `LAG()`
compares true consecutive months; share of all complaints for that product and month; month-over-
month change only when the previous month had ≥ 20 complaints; `month_status` flags months still
affected by the CFPB's publication lag (≤ 15 days).

| received_month | product | category | complaints | share of product % | prev month | MoM % | status |
|---|---|---|---|---|---|---|---|
| 2026-08 | Money transfer, virtual currency, or money service | Fraud or scam | 893 | 27.1 | 1,051 | −15.0 | complete |
| 2026-09 | Money transfer, virtual currency, or money service | Fraud or scam | 972 | 27.9 | 893 | 8.8 | complete |
| 2026-10 | Money transfer, virtual currency, or money service | Fraud or scam | 1,057 | 26.6 | 972 | 8.7 | complete |
| 2026-11 | Money transfer, virtual currency, or money service | Fraud or scam | 583 | 24.5 | 1,057 | −44.8 | incomplete (publication lag) |
| 2026-10 | Credit card | Unauthorized transaction | 643 | 6.5 | 537 | 19.7 | complete |
| 2026-11 | Credit card | Unauthorized transaction | 402 | 6.4 | 643 | −37.5 | incomplete (publication lag) |

Reading: in money-transfer / virtual-currency complaints, roughly 1 in 4 to 1 in 3 is filed as
"Fraud or scam" every month (24.5–33.3 %). The November drop is a publication-lag artefact, which is
why the query labels the month incomplete instead of reporting a real decline.

## Q2 — `queries/02_company_geography_hotspots.sql`
*Which companies and regions receive the most fraud-related complaints, and how is that changing?*

Top 10 companies and top 10 states (min. 100 complaints in the period to be ranked); change =
latest complete month (2026-10) vs. previous month, shown only if the previous month had ≥ 20.

| type | rank | entity | all complaints | fraud-related | share % | 2026-10 | 2026-09 | MoM % |
|---|---|---|---|---|---|---|---|---|
| company | 1 | Block, Inc. | 15,341 | 6,318 | 41.2 | 584 | 565 | 3.4 |
| company | 2 | Paypal Holdings, Inc | 13,122 | 5,056 | 38.5 | 635 | 483 | 31.5 |
| company | 3 | Chime Financial Inc | 11,472 | 3,406 | 29.7 | 350 | 305 | 14.8 |
| company | 4 | BANK OF AMERICA, NATIONAL ASSOCIATION | 17,934 | 2,742 | 15.3 | 237 | 240 | −1.3 |
| company | 5 | JPMORGAN CHASE & CO. | 18,924 | 2,599 | 13.7 | 243 | 213 | 14.1 |
| state | 1 | California (CA) | 34,296 | 4,756 | 13.9 | 469 | 419 | 11.9 |
| state | 2 | Florida (FL) | 23,681 | 3,400 | 14.4 | 340 | 269 | 26.4 |
| state | 3 | Texas (TX) | 21,700 | 3,321 | 15.3 | 316 | 277 | 14.1 |

Reading: payment-app providers have by far the highest fraud-related *share* of their complaints
(38–41 %), large banks the highest total volumes. State rankings largely follow population. The
3,078 complaints without a state are kept as the "Not provided" geography member (they are counted,
never dropped), and the reconciliation check confirms company and state rows each sum to the full
fact table when no ranking limit is applied.

## Q3 — `queries/03_company_response_analysis.sql`
*How do company responses and timely-response rates differ across complaint categories?*

| category (all products) | complaints | closed w/ explanation | monetary relief | non-monetary relief | in progress | untimely | monetary relief % of closed | timely % | avg days received→company |
|---|---|---|---|---|---|---|---|---|---|
| Fraud or scam | 11,479 | 9,795 | 835 | 395 | 399 | 55 | 7.5 | 98.5 | 2.02 |
| Unauthorized transaction | 24,056 | 17,355 | 4,319 | 946 | 1,398 | 38 | 19.1 | 99.1 | 1.68 |
| Purchase dispute | 26,018 | 17,883 | 5,868 | 735 | 1,508 | 24 | 23.9 | 99.0 | 1.88 |
| Identity theft or account security | 416 | 278 | 8 | 106 | 20 | 4 | 2.0 | 98.1 | 2.39 |
| Other / not fraud-related | 172,948 | 129,402 | 19,463 | 14,677 | 8,861 | 545 | 11.9 | 98.6 | 1.85 |
| **All categories** | **234,917** | 174,713 | 30,493 | 16,859 | 12,186 | 666 | 13.7 | 98.7 | 1.85 |

Reading: "Fraud or scam" complaints (in this scope all filed under money transfer / virtual currency) end with monetary
relief far less often (7.5 % of closed complaints) than unauthorized-transaction (19.1 %) or
purchase-dispute complaints (23.9 %). Timely-response rates are uniformly ~98–99 %.

Limitations stated in the query: the CFPB publishes **no company-response date** (so resolution
time cannot be measured; `days_received_to_company` is only the CFPB's routing time) and **no relief
amount**; "monetary relief" describes how the company closed the complaint, not that fraud occurred.

## EXPLAIN — Q3 on the marts (`EXPLAIN ANALYZE`, real data, total 0.053 s)

Plan from bottom to top (verbatim operator names from DuckDB):

1. **TABLE_SCAN `marts.fact_complaint`** — sequential scan, 234,917 rows; projection pushdown: only
   the 8 columns the query uses are read (`product_issue_key, complaint_count, company_response,
   has_monetary_relief, is_in_progress, has_any_relief, is_timely_response, days_to_company`). DuckDB
   adds a **dynamic filter** `product_issue_key >= 1 AND <= 384` derived from the join's build side.
2. **TABLE_SCAN `marts.dim_product_issue`** — 384 rows, 3 columns.
3. **HASH_JOIN (INNER) `product_issue_key = product_issue_key`** — the small dimension is the hash
   (build) side; output 234,917 rows: exactly the fact row count, i.e. the join does **not inflate**
   the fact (one dimension row per key).
4. **PROJECTION** — evaluates the `company_response = '…'` predicates once per row for the `FILTER` clauses.
5. **HASH_GROUP_BY** — one pass computes all three GROUPING SETS (category × product, category,
   grand total) with `count_star() FILTER (WHERE …)`, `avg`, `quantile_disc`: 17 groups, 0.12 s
   (the most expensive operator, dominated by the exact 90th percentile).
6. **PROJECTION / ORDER_BY** — rates and labels, 17 rows sorted.

No filter is applied before aggregation because Q3 deliberately covers the whole period; there is
no index scan (DuckDB scans columnar segments; at 235k rows a full scan is the right plan).

## EXPLAIN — partition pruning on the Parquet layer

```sql
SELECT product, count(*) AS complaints
FROM read_parquet('<current export>/received_month=*/*.parquet', hive_partitioning = true)
WHERE received_month = '2026-10' AND issue = 'Fraud or scam'
GROUP BY product
```
`EXPLAIN ANALYZE` (total 0.0041 s) shows on the `TABLE_SCAN` (function `READ_PARQUET`):
`File Filters: (received_month = '2026-10')`, **`Scanning Files: 1/12`, `Total Files Read: 1`**,
and the `issue = 'Fraud or scam'` predicate pushed into the scan (`Filters:`); projection = `product`
only. This is the evidence for the monthly partitioning decision (D8): a one-month question reads
one of the twelve files. Timing (average of 5 warm runs, same answer 1,057): Parquet one month
3.0 ms, Parquet all months 4.6 ms, DuckDB marts one month 2.2 ms. At this data size all are
interactive; the pruning matters for growth, not for today's latency. No further benchmarking was done.
