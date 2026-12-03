# API Research — R1 Source Selection

_Session: 2026-11-10. Evidence labels: **[REQ]** verified by a real request today, **[DOC]** official documentation, **[ASSUMP]** assumption needing confirmation, **[UNKNOWN]**._

## Core finding

No free public REST API exposes real **bank card transactions**. Card data is protected by PCI-DSS, banking secrecy and privacy law (KVKK/GDPR/GLBA). APIs that do return card transactions, such as Plaid, Stripe and open-banking sandboxes, need an account and return sandbox or synthetic data about your own account. That makes them not "public" in the R1 sense, and they cannot be used for population-level analytics. **[ASSUMP]**: based on domain knowledge. I found no counter-example.

So the original idea (card-transaction stream to fraud rules) cannot be met *literally* by R1. These candidates keep as much of it as possible.

## Candidate comparison

| Criterion | A. CFPB Consumer Complaint DB | B. mempool.space (Bitcoin) | C. USAspending.gov |
|---|---|---|---|
| Domain fit | Banking fraud: unauthorised transactions, disputed card purchases, "Fraud or scam", by bank/product/state | Real *transactions*, but crypto, not banking | Real federal *payments*, a government-spending fraud angle |
| Free, no card | Yes, no key [REQ] | Yes, no key [REQ] | Yes, no key [REQ] |
| JSON REST | GET, JSON [REQ] | GET, JSON [REQ] | **POST** search, JSON [REQ] |
| Pagination | `size`/`frm` and `search_after` cursor; size 1000 and 10000 tested OK [REQ] | `/block/:hash/txs/:start_index`, 25 per page [REQ][DOC] | `page`/`limit`, `hasNext` [REQ] |
| Reported total | `hits.total.value` (exact, `relation: eq`) [REQ] | Block `tx_count` [REQ] | No total in response [REQ] |
| Rate limit | Not documented [UNKNOWN]. No rate-limit headers seen [REQ] | Enforced but numbers not published; 429 and bans possible [DOC] | [UNKNOWN] |
| Licence / storage | `_meta.license: "CC0"` in every response [REQ] (public domain) | ToS only linked; storage not addressed [UNKNOWN] | US federal public data [ASSUMP] |
| Change detection | `date_received_min/max` filter, `sort=created_date_asc`; `company_response` changes after publication (e.g. "In progress" to "Closed…") → needs a lookback window | Block height increases strictly (clean HWM); reorgs at the tip | `last_modified_date` [ASSUMP], not yet tested |
| Volume | ~20k/month for 4 payment products (Oct-2026: CC 8,452; checking/savings 7,899; money transfer 3,371; prepaid 465) [REQ] | ~2,700 tx/block × 144 blocks/day ≈ 390k tx/day → ~15k requests/day (too heavy against unpublished limits) | Large |
| Personal data | No names or accounts; ZIP masked to 5/3/blank digits [DOC] | Pseudonymous addresses (linkable, so a KVKK concern) | Company recipients |
| Fraud labels | None; issue taxonomy *is* the consumer's fraud classification | None | None |

## Proof of work: CFPB (candidate A)

```
GET https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/
    ?size=3&frm=0&product=Credit%20card&date_received_min=2026-10-01&sort=created_date_desc&no_aggs=true
→ HTTP 200, Content-Type: application/json, ETag present, no rate-limit headers
```
```json
{"hits":{"total":{"value":3008,"relation":"eq"},"hits":[{"_id":"32206635","_source":{
  "complaint_id":"32206635","date_received":"2026-11-08T05:01:45.000Z","product":"Credit card",
  "sub_product":"General-purpose credit card or charge card",
  "issue":"Problem with a purchase shown on your statement",
  "sub_issue":"Credit card company isn't resolving a dispute about a purchase on your statement",
  "company":"NAVY FEDERAL CREDIT UNION","state":"VA","zip_code":"[REDACTED_ZIP_CODE]","timely":"Yes",
  "company_response":"In progress","submitted_via":"Web","tags":null, "...":"..."},
  "sort":[1794114105000,"32206635"]}]},
 "_meta":{"license":"CC0","last_updated":"2026-11-10T12:00:00-05:00","total_record_count":19045222}}
```
Page 2 (`frm=3`) → 200 with different records. Cursor (`search_after=<sort of last hit>`) → 200, continues ascending [REQ].
Measured: ~683 bytes per hit (raw JSON); a 1000-record page is ~640 KB and takes ~2.3 s.

Publication lag: complaints are published "after the company responds or after 15 days, whichever comes first" [DOC: consumerfinance.gov/complaint/data-use].

## Raw probe files
Kept out of the repo (scratchpad). Re-run the request above to reproduce.

## Open items
- **Decision needed from the student:** which candidate (changes the unit from *transaction* to *complaint* for A).
- Source uniqueness: confirm that no classmate has proposed the same API.
- CFPB rate limit is undocumented. Plan a conservative 1 request/s and handle 429/`Retry-After`.

---

## Re-verification for implementation — 2026-12-01

_All items below were measured with real HTTP requests on 2026-12-01 (curl and the project's own
extractor). Labels as above. This section supersedes earlier statements where they differ._

| Item | Finding | Evidence |
|---|---|---|
| Endpoint | `GET https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/` still live, HTTP 200, `application/json`, no key | [REQ] |
| Licence | `_meta.license = "CC0"` in every response | [REQ] |
| Freshness | `_meta.last_updated`, `last_indexed`, `is_data_stale`, `has_data_issue` present; recorded in each manifest | [REQ] |
| Total | `hits.total = {value, relation: "eq"}` — exact | [REQ] |
| Rate limit | Still undocumented; no rate-limit or `Retry-After` headers on any successful response today (including all 235 requests of the full snapshot); no 429 seen. Policy unchanged: ≤ 1 request/s, backoff on 429/5xx | [REQ] |
| **CDN User-Agent block** | UA `aie335-cfpb-pipeline/0.1` → **HTTP 403 "Access Denied"** (HTML, from the CDN); `curl/8.0` and `python-requests/2.34.2 aie335-cfpb-pipeline/0.1` → 200. Extractor sends the latter (decision D14) | [REQ] |
| Offset limit | `frm=20000` → HTTP 400 `{"frm": ["Ensure this value is less than or equal to 10000."]}`. Full snapshots must use the cursor | [REQ] |
| Cursor | `search_after=<epoch_ms>_<complaint_id>` (the last hit's `sort` values joined by `_`) with `sort=created_date_asc` continues correctly; whole 234,917-record scope paged with 0 duplicates and 0 gaps | [REQ] |
| Page size | `size=1000` → 200 (≈ 635 KB, 1.4 s average over 235 pages); `size=10001` → HTTP 424 `{"error": "There was an error calling OpenSearch"}`. The OpenAPI spec says max 100 — **spec and live behaviour disagree** | [REQ] [DOC] |
| `date_received_max` | **Inclusive** live: 11-20..11-20 = 266, 11-21..11-21 = 132, 11-20..11-21 = 398. The OpenAPI spec says *exclusive* ("date < date_received_max") — **disagree**; the loader re-checks dates | [REQ] [DOC] |
| Day boundaries | UTC: a one-day window returned `date_received` from `T00:02Z` to `T23:53Z` | [REQ] |
| Unknown filter value | `product=Nonexistent` → HTTP 200 with total 0 (silent). Extractor refuses a run with total 0 | [REQ] |
| Schema | Exactly 15 `_source` fields in all 234,917 in-scope records (see `DATA_DICTIONARY.md`). No narrative, no `consumer_disputed`, no `consumer_consent_provided` | [REQ] |
| Field changes | Release notes: narratives removed (release 24, Sep 2026); "Consumer disputed" / "Consumer consent provided" removed from exports (release 22, Jun 2026); filtered exports limited to 100k CSV rows, JSON export retired (release 23, Jul 2026) — the search API used here is unaffected | [DOC] cfpb.github.io/api/ccdb/release-notes.html |
| Publication lag | "Complaints are published after the company responds … or after 15 days, whichever comes first" | [DOC] cfpb.github.io/api/ccdb/ |

Official references: API docs <https://cfpb.github.io/api/ccdb/>, field reference
<https://cfpb.github.io/api/ccdb/fields.html>, OpenAPI spec
<https://raw.githubusercontent.com/cfpb/ccdb5-api/main/swagger-config.yaml>.

### Scope measurement (aggregations, `date_received` 2025-12-01 … 2026-12-01)

| Product | Complaints |
|---|---|
| Credit reporting or other personal consumer reports | 6,733,965 |
| Debt collection | 312,701 |
| **Credit card** | **98,179** |
| **Checking or savings account** | **91,135** |
| **Money transfer, virtual currency, or money service** | **39,141** |
| Mortgage | 34,628 |
| … (7 more) | |
| **Prepaid card** | **6,462** |
| All products | 7,386,388 |

Chosen scope (bold) = 234,917 complaints → decision D12 in `TECHNICAL_DECISIONS.md`.
Relevant issues inside it include "Fraud or scam" 11,479, "Unauthorized transactions or other
transaction problem" 7,292, "Problem with a purchase shown on your statement" 33,060.
`company_response`: Closed with explanation 174,713; Closed with monetary relief 30,493; Closed
with non-monetary relief 16,859; In progress 12,186; Untimely response 666.

### Full-scope extraction result (run `20261201T205722Z`)

235 requests, 0 retries, 234,917 records = `hits.total` on the first and last page, 234,917
unique `complaint_id`, 148.4 MB raw, 5 min 33 s, `date_received` 2025-12-01T00:02:21Z …
2026-11-30T22:07:30Z. All page checksums re-verified from disk.

### Open items resolved
- ~~Decision on candidate~~: CFPB (D1).
- ~~Rate limit~~: still undocumented; conservative policy implemented and exercised.
- Source uniqueness among classmates: no evidence found in the repository; confirm with the instructor if required.
