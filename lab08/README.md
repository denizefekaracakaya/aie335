# Lab 08 - Transformations with Spark: a star schema kept up to date with CDC

| File | What it is |
|---|---|
| `AIE 335 Lab08 Document.ipynb` | the notebook, run from top to bottom on Databricks Serverless, with its outputs |
| `README.md` | this file |

The pipeline reads the five `classicmodels` CSV files of 31 May 2005 into **silver** Delta tables, builds a
**gold** star schema and three reports from them, and then applies two nights of Debezium change events
(`changes_001.json`, `changes_002.json`) to silver with `MERGE INTO`, rebuilding gold after each night.

```
CSV (first load) --overwrite--> silver_* (5 tables) --build_gold()--> dim_customers, dim_products, dim_dates
JSON (CDC, nightly) --MERGE INTO-->     |                              fact_orders
                                        |                              finance_report, sales_report, management_report
```

| Function (notebook) | What it does |
|---|---|
| `load_silver()` | reads the 5 CSV files with an explicit schema and saves them as `silver_<table>` (overwrite) |
| `build_gold()` | builds the 3 dimensions, `fact_orders` and the 3 reports from silver (overwrite) |
| `apply_changes(path)` | reads one change file, keeps the newest event per primary key, and `MERGE`s it into each silver table |
| `fingerprint()` | rows + a checksum of the content of every table, to prove that a second run changes nothing |

## 1. Decisions (Part 2)

| Decision | Choice | Why |
|---|---|---|
| **Grain** | One row of `fact_orders` = one **order line**, identified by `(ordernumber, productcode)` | All three questions are sums over order lines. The CDC events of `orderdetails` use the same key, so a change touches exactly one fact row. |
| **Keys** | Built-in `xxhash64` of the natural key (`fact_order_key` from `ordernumber` + `productcode`) | Deterministic: the same customer gets the same key in every run, and the new customer 500 does not renumber the others (`row_number()` would). `monotonically_increasing_id()` can change between runs. A built-in runs in the JVM; a UDF would not. |
| **Joins** | `LEFT JOIN` from `silver_orderdetails` to orders, products and the dimensions | No order line can disappear. A missing customer or product leaves a `NULL` key, which the check reports, instead of silently losing revenue as an inner join would. |
| **Gold** | Rebuilt completely from silver after every change file | ~3,000 rows: seconds. One change can move many gold rows (a new buy price changes the profit of every old line of that product). Overwrite is simple and idempotent. The traceable history is in silver, which only changes by `MERGE`. |
| **Which event wins** | The newest event per primary key: `row_number()` over the key, ordered by `ts_ms` desc; ties: a delete wins, then the raw text | The file is not in time order and events can repeat; `MERGE` allows only one source row per target row. A Debezium event carries the whole row, so the newest one is the final state. |
| **Deletes** | Inside the same `MERGE`: `WHEN MATCHED AND s._op = 'd' THEN DELETE`; the key comes from `before` | One transaction per table and night, visible in `DESCRIBE HISTORY` as `numTargetRowsDeleted`. A repeated delete matches nothing and does nothing. |

Other decisions:

- **Explicit schemas** for the CSV files, not `inferSchema`: prices and credit limits are `decimal(10,2)` (exact
  sums, no floating-point error), dates are `date`, `postalcode` is text (`08022` keeps its zero).
- **`multiLine` + `escape '"'`**: `products.csv` has 119 lines for 110 products.
- **Silver keeps the source values; gold cleans them.** `clean()` trims every text and collapses runs of spaces;
  `contact_name = clean(concat_ws(" ", clean(first), clean(last)))`. The same spaces arrive again through CDC
  (`"Selin "`, `"Turkey "`), and gold handles both.
- `profit = priceeach - buyprice` (one unit, current buy price); `discount_percentage = (msrp - priceeach) / msrp
  * 100`, rounded to 4 decimals. The reports multiply by `quantity_ordered`.

## 2. Prediction and the checks (Parts 3 and 4)

**Prediction:** Sales at `check(0)`, if the text were used as it is: 44 `contactfirstname` values end with a
space and 2 customers have the country `"Norway  "`. With the cleaning built in, I expected the first real risk
at `check(1)`: two updates of order 10425 / S18_2238 in one file, not in time order (a `MERGE` error for
Platform, or quantity 40 instead of 45 for Sales), and at `check(2)` the repeated insert of order 10426.

**What happened: nobody complained at any check.**

| Check | Result | Rows in fact_orders | Total revenue | Total profit |
|---|---|---:|---:|---:|
| `check(0)` | All stakeholders are happy after 0 change file(s). | 2,996 | 9,604,190.61 | 3,825,880.25 |
| `check(1)` | All stakeholders are happy after 1 change file(s). | 2,997 | 9,611,950.28 | 3,829,003.10 |
| `check(2)` | All stakeholders are happy after 2 change file(s). | 3,000 | 9,616,040.28 | 3,825,774.75 |

Which decisions prevented which complaint at `check(0)`:

| Decision | Complaint it prevented |
|---|---|
| `clean()` (trim, one space) in gold | Sales: extra spaces in `contact_name` (44 rows) and `country`; Norway twice in `sales_report` |
| `multiLine`, `escape` | Platform: `silver_products` has the wrong number of rows (not 110) |
| decimals and dates in the schema | Finance/Sales: totals off by rounding; Management: `order_date` not joinable to `dim_dates` |
| `xxhash64` keys | Platform: keys not unique / different after a second run |
| `overwrite` | Platform: the second run would double every table |

**Idempotency, shown and not only claimed.** The pipeline ran twice on the first load, and the first change file
was applied twice (a restarted night job). Both times `fingerprint()` (rows + a sum of `xxhash64` over all
columns, per table) was equal for all 12 tables, so the rows, the values and the surrogate keys did not change.

So my prediction was **partly right**: the problems were real and in the places I expected, but the decisions in
Part 2 handled them before any check ran.

## 3. The difficult events (Part 4)

Looking at `changes_001.json` first (schema, events, `groupBy(table, op)`) showed 8 events in 3 tables and one row
changed twice: order 10425 / S18_2238.

| Event | Difficulty | Handling |
|---|---|---|
| 10425 / S18_2238: `u` 28→40 (11:05) and `u` 40→45 (15:40), the later one **first** in the file | 2 source rows for 1 target row; in file order 40 would win | newest `ts_ms` per key → 45. In the history, night 1 has `numSourceRows` 4 for 5 events. |
| Order 10408: `d` in `orders` and `orderdetails` | `after` is `NULL` | key = `coalesce(after.k, before.k)`; `WHEN MATCHED AND _op = 'd' THEN DELETE` |
| Order 10426: the `c` event of 1 June comes again in file 2 | a blind insert would duplicate it | `MERGE` on the primary key turns it into an update with the same values (`silver_orders` 327 rows) |
| `orderdate: 12935`, `priceeach: "151.00"` | Debezium types are not the silver types | per-table Debezium schema (date → int, decimal → text), then `date_add('1970-01-01', n)` and `cast` |
| 4 tables in one file | the inferred `after` struct mixes all columns | `before`/`after` read as raw JSON text, parsed per `source.table` with that table's schema |
| Customer 500 `"Selin "`, `"Turkey "` | extra spaces again | gold `clean()` → `Selin Demir`, `Turkey` |

**History of `silver_orderdetails`** (`DESCRIBE HISTORY`, `operationMetrics`):

| Version | Operation | numSourceRows | Inserted | Updated | Deleted | Copied | numOutputRows |
|---|---|---:|---:|---:|---:|---:|---:|
| 0 | CREATE OR REPLACE TABLE AS SELECT (first load) | | | | | | 2,996 |
| 1 | CREATE OR REPLACE TABLE AS SELECT (same load, next night) | | | | | | 2,996 |
| 2 | MERGE `changes_001.json` | 4 | 2 | 1 | 1 | 0 | 3 |
| 3 | MERGE `changes_001.json` again (restart) | 4 | 0 | 3 | 0 | 0 | 3 |
| 4 | MERGE `changes_002.json` | 4 | 3 | 1 | 0 | 0 | 4 |
| 5 | OPTIMIZE (started by Databricks itself) | | | | | | |

`numTargetRowsCopied` is 0 and `numOutputRows` is only the rows written (2 inserted + 1 updated): Databricks uses
deletion vectors, so a `MERGE` marks the old versions of the changed rows as deleted instead of rewriting the
whole file. Version 5 is an automatic `OPTIMIZE` (predictive optimization) that compacts the small files the
merges left behind; it does not change any row. Version 3 shows what a restart does: the two lines of order 10426 and the line of 10425 are matched and
"updated" with the values they already have, and the delete of 10408 finds nothing. The table is the same, but the
history has one more entry. Idempotency is about the state of the table, not about the log; the log keeping every
run is exactly what Platform asked for.

**Time travel:** the version before the first change file is read from the history (the last
`... AS SELECT`, version 1 here). `VERSION AS OF 1` shows order 10425 / S18_2238 with `quantityordered` **28**;
today it is **45**.

## 4. A Python UDF or a built-in function? (Part 5)

Both gave the same quarter for all 1,096 days (0 different). On Databricks Serverless the UDF plan has three
steps that the built-in plan does not have:

```
+- PhotonArrowBatchSource
   +- ArrowEvalPython [quarter_udf(date_key)], [pythonUDF0], 101
      +- PhotonArrowResultStage
         +- PhotonArrowBatchSink ...
```

`ArrowEvalPython` is the line: every row leaves the Photon engine, is converted to Arrow, sent in batches to a
Python worker process, run through the Python function one value at a time, and the result is converted back and
returned to Photon. (Locally, on open-source Spark, the same step is called `BatchEvalPython`.) With the built-in,
the plan is only `PhotonProject [date_key, quarter(date_key) AS quarter_builtin]` directly on the `PhotonScan`. Catalyst cannot look inside a UDF, so it cannot optimize it or generate code
for it, and every row pays for the trip to Python. The built-in is better whenever Spark has the function. A UDF is
still needed for logic that Spark's functions cannot express (a company-specific rule, or a Python library such as
a parser or a model); then a `pandas_udf` (Arrow batches) keeps the cost lower.

## 5. Three questions

**Customer 103 moved from France to Belgium on 1 June. `sales_report` now counts all their old orders as Belgium.
When is that wrong? What would you change if Sales wanted the old orders to stay in France?**

`dim_customers` is a Type 1 dimension: the `MERGE` overwrote the country, so the history is gone. That is fine for
"where are our customers now?", but wrong for "how much did we sell in France in 2003-2005?": after the first night
the 22,314.36 of revenue of customer 103 moved from France to Belgium in `sales_report` (Belgium 100,068.76 →
122,383.12), although none of those orders was placed in Belgium.
Sales targets, commissions or tax by country would be computed on the wrong country. To keep old orders in France,
I would make `dim_customers` a **Type 2** dimension: a new row for every change, with `valid_from`, `valid_to` and
`is_current`, and a surrogate key per version (from `customernumber` + `valid_from`). `fact_orders` would join on
the version that was valid on `order_date`, so the 2003-2005 orders keep the France row and orders after 1 June get
the Belgium row. In silver, the CDC events would have to be kept (append the change log) instead of only merging
the latest state, because `ts_ms` is what gives `valid_from`. A simpler alternative is to copy the country into the
fact at the time of the order, but that only works for the columns that are copied.

**The buy price of S18_1749 changed on 2 June, and the profit of all its old orders changed too. When is that
wrong, and how would you keep the profit of the old orders?**

The company keeps only the current buy price, so `profit` of every old line of S18_1749 dropped by 5.30 per unit
(86.70 → 92.00). The total profit fell from 3,829,003.10 to 3,825,774.75 although three order lines were added.
That is wrong for anything historical: the margin of a sale made in 2004 did not change in 2005, so a profit report
for 2004 (or a bonus paid on it) can no longer be reproduced. To keep it, the cost has to be stored at the time of
the sale: either the source writes the buy price into the order line, or the pipeline keeps a Type 2 history of
product prices (from the CDC events, with `valid_from`/`valid_to`) and the fact takes the price that was valid on
`order_date` and stores the profit as a fixed fact. Then a rebuild of gold no longer changes the past. The current
approach stays useful for a different question: "what would these orders earn at today's cost?".

**Which of your decisions is right here but would be wrong in another company? Why?**

**Rebuilding all of gold after every change file.** Here it is right: 3,000 order lines, 16 events a night, a
rebuild takes seconds and cannot get out of step with silver. In a company with hundreds of millions of order lines
and a small number of changes a night, rereading and rewriting every table every night would cost hours of compute
and money (on Databricks Free Edition it would also hit the daily quota) for a few changed rows. There, gold would
also be updated with `MERGE`: only the fact rows of the changed order lines, plus the rows affected by a changed
dimension (for example via Delta's change data feed), and the reports recomputed only for the affected countries,
product lines and quarters. The same holds for **Type 1 dimensions**: right for a lab where the teams expect current
values, wrong for a company whose reports must be reproducible (see the two questions above).

## How to run it

1. In Databricks (Free Edition, Serverless), import the notebook into your workspace folder.
2. Run the first cell: it creates the schema `lab08` and the volume `files`, and lists the files in
   `/Volumes/<catalog>/lab08/files/`. Upload the five CSV and two JSON files to that volume (Catalog → `lab08` →
   Volumes → `files` → *Upload to this volume*) and run the cell again until it lists all seven.
3. *Run all.* The notebook runs the first load twice, `check(0)`, the first night twice, `check(1)`, the second
   night, `check(2)`, the history, time travel and Part 5.
