# Data Dictionary

## 1. Source fields (CFPB API `_source`)

Verified against the live API on 2026-12-01 (every record of the full-scope snapshot was
checked, see `PROJECT_STATUS.md`) and the official field reference
(<https://cfpb.github.io/api/ccdb/fields.html>). Each complaint has exactly these 15 fields.

| API field | Type in API | Definition (CFPB) | Modelled layers | Reason |
|---|---|---|---|---|
| `complaint_id` | string of digits | Unique identification number for a complaint | **Keep** | Business key, upsert key, uniqueness check |
| `date_received` | ISO-8601 UTC timestamp | Date the CFPB received the complaint | **Keep** | Scope filter, partition key, date dimension. *Not* a modification timestamp |
| `date_sent_to_company` | ISO-8601 UTC timestamp | Date the CFPB sent the complaint to the company | **Keep** | Days from receipt to the company (Q3) |
| `product` | categorical text | Product type the consumer identified | **Keep** | Scope and product dimension (Q1) |
| `sub_product` | categorical text, may be null | Sub-product the consumer identified | **Keep** | Product dimension drill-down |
| `issue` | categorical text | Issue the consumer identified (values depend on product) | **Keep** | Input to the derived fraud indicator |
| `sub_issue` | categorical text, may be null | Sub-issue (values depend on product and issue) | **Keep** | Input to the derived fraud indicator |
| `company` | categorical text | The company the complaint is about | **Keep** | Company dimension (Q2, Q3); a legal entity, not a person |
| `state` | categorical text, may be null | State of the consumer's mailing address | **Keep** | Geography dimension (Q2); too coarse to identify anyone |
| `company_response` | categorical text | How the company responded, e.g. "Closed with explanation", "In progress" | **Keep** | Resolution outcome (Q3); changes over time (drives the upsert) |
| `timely` | "Yes" / "No" | Whether the company gave a timely response | **Keep** | Timely-response rate (Q3) |
| `submitted_via` | categorical text | Channel (Web, Referral, Phone, …) | **Keep** | Drill-down attribute |
| `zip_code` | text (5 digits, 3 digits, or empty) | Consumer's mailing ZIP code (masked by the CFPB for small areas) | **Drop** | Quasi-identifier; KVKK data minimisation; `state` answers Q2 |
| `tags` | text, may be null | "Older American" / "Servicemember" | **Drop** | Reveals age or military status; no question needs it |
| `company_public_response` | text, may be null | Company's optional public statement from a preset list | **Drop** | Answers no stakeholder question |

**Fields that no longer exist** (do not expect them): `complaint_what_happened` (consumer
narrative; removed from the database in release 24, September 2026), `consumer_disputed` and
`consumer_consent_provided` (removed from exports in release 22, June 2026). Neither the live
responses nor the field reference contain them.

**Search envelope** (`_index`, `_id`, `_score`, `sort`, `took`, `_shards`, `hits.total`,
`_meta`): kept in the raw zone and the manifest (`hits.total` for completeness, `_meta.license`
and `_meta.last_updated` for licence and freshness); never loaded into analytical tables.
`_id` repeats `complaint_id`; `sort` is only the pagination cursor.

## 2. Where each field lives

| Layer | Contents |
|---|---|
| Raw zone (`data/raw/`) | Exact API responses including `zip_code` and `tags`; kept for the project's duration, compressible, never deleted or redacted automatically (decisions D21, D31) |
| Manifest | Run metadata, query parameters, per-page checksums, counts, `_meta` subset (licence, freshness flags) |
| DuckDB `core.complaints` | Only the 12 fields marked **Keep** (dates parsed to UTC `TIMESTAMP`), plus the columns below |
| Parquet (`data/parquet/complaints`) | The 12 kept fields + `content_hash`; `received_month` as hive partition |
| `staging` / `marts` schemas | Typed and modelled data, see section 4 |

## 3. `core.complaints` (DuckDB, `warehouse/cfpb.duckdb`)

| Column | Type | Origin | Meaning |
|---|---|---|---|
| `complaint_id` | VARCHAR, PRIMARY KEY | source | business key |
| `date_received`, `date_sent_to_company` | TIMESTAMP (UTC) | source, parsed | `date_received` is NOT a modification time |
| `product` … `submitted_via` (9 columns) | VARCHAR | source, unchanged | as published |
| `content_hash` | VARCHAR (64 hex) | derived | SHA-256 of the canonical kept fields (decision D17) |
| `first_loaded_run_id` | VARCHAR | operational | extraction run that first inserted the complaint |
| `last_changed_run_id` | VARCHAR | operational | run that last changed its content |
| `first_loaded_at`, `last_changed_at` | TIMESTAMP (UTC) | operational | when our pipeline did that; not a source time |

`ops.snapshot_runs` and `ops.quality_results` hold only pipeline metadata (no complaint data).

## 4. Analytical model (Sprint 3)

### Parquet export columns
`complaint_id` VARCHAR, `date_received` TIMESTAMP, `date_sent_to_company` TIMESTAMP, `product`,
`sub_product`, `issue`, `sub_issue`, `company`, `state`, `company_response`, `timely`,
`submitted_via`, `content_hash` (all VARCHAR); partition column `received_month` (`YYYY-MM` of
`date_received`, UTC) comes from the directory name.

### `staging.stg_complaints` (one row per complaint)
Source columns renamed (`company` → `company_name`, `state` → `state_code`, `timely` →
`timely_raw`, `date_received` → `received_at`, `date_sent_to_company` → `sent_to_company_at`)
plus derived `received_date`, `sent_to_company_date` (DATE), `is_timely_response` (`timely = 'Yes'`).

### `marts.fact_complaint` — grain: one row per CFPB complaint
| Column | Type | Kind | Meaning |
|---|---|---|---|
| `complaint_id` | VARCHAR | PK, degenerate dim | source business key |
| `received_date_key` | INTEGER | FK → dim_date | day the CFPB received the complaint |
| `sent_date_key` | INTEGER | FK → dim_date | day the CFPB sent it to the company |
| `company_key` | INTEGER | FK → dim_company | |
| `product_issue_key` | INTEGER | FK → dim_product_issue | |
| `geography_key` | INTEGER | FK → dim_geography | 0 = state not provided |
| `company_response` | VARCHAR | degenerate dim | source value |
| `submitted_via` | VARCHAR | degenerate dim | source value |
| `received_month` | VARCHAR | convenience | `YYYY-MM` |
| `complaint_count` | INTEGER | measure | always 1 (additive) |
| `days_to_company` | BIGINT | measure | days from receipt to sending to the company (NOT company response time; the source has no response date) |
| `is_timely_response` | BOOLEAN | flag | source `timely = 'Yes'` |
| `is_in_progress` | BOOLEAN | flag | `company_response = 'In progress'` |
| `has_monetary_relief` | BOOLEAN | flag | `company_response = 'Closed with monetary relief'` (an outcome, not proof of fraud) |
| `has_any_relief` | BOOLEAN | flag | monetary or non-monetary relief |

### Dimensions
| Table | Key | Business key | Attributes |
|---|---|---|---|
| `dim_date` | `date_key` (YYYYMMDD) | `full_date` | year, quarter, month, month_name, year_month, month_start_date, iso_week, iso_day_of_week, day_name, is_weekend |
| `dim_company` | `company_key` | `company_name` | — (the source has no other company attribute) |
| `dim_product_issue` | `product_issue_key` | (product, sub_product, issue, sub_issue) | `fraud_indicator_category`, `is_fraud_related`, `matched_rule_priority` (derived, D24) |
| `dim_geography` | `geography_key` (0 = not provided) | `state_code` | `state_name`, `census_region` (U.S. Census Bureau regions; Territory / Military / Freely associated state otherwise), `geography_type` |
| `ref_fraud_indicator_rules` | `rule_priority` | (match_issue, match_sub_issue) | category, is_fraud_related |

`fraud_indicator_category` is an indicator of the complaint topic chosen by the consumer, **not**
a ground-truth fraud label.
