# Lab 06 - Storage: object storage, a simple data lake, file formats and a Delta table

| Folder / file | What it is |
|---|---|
| `AIE 335 Lab06 Document.ipynb` | the lab, run from top to bottom (Parts A-E, G; Part F was done in Databricks) |
| `extract.py` | Lab 02's extractor, copied: today's raw pages of carts, products and users |
| `raw/`, `lake/`, `.env` | data and settings, kept out of git (the code rebuilds them) |

## What the runs showed

- **A**: carts 208 rows, products 194 rows, users 208 rows, 7 pages each. moto at `127.0.0.1:5001`.
- **B**: versioning `Enabled`. `products/page_0001.json` uploaded (44,090 bytes). The first
  product's price changed 9.99 -> 10.99 and the page was uploaded again (46,668 bytes): the bucket
  then held **two versions**, and reading the older version gave back 9.99.
- **C**: 208 carts = `total` (raw zone complete). 800 cart items in 24 categories, written to
  `lake/silver/cart_items/category=<value>/` as 24 Parquet files, registered as the view
  `silver_cart_items` in `lake/catalog.duckdb`. Gold `revenue_by_category`: vehicle 1,682,064.05,
  motorcycle 609,460.61, mens-watches 593,063.86 on top.
- **D1**: 800,000 rows -> CSV 48.6 MB, JSON 116.6 MB, Parquet 3.4 MB.
- **D2**: uncompressed 6.6 MB (0.05 s), snappy 3.4 MB (0.05 s), gzip 2.4 MB (0.16 s), zstd 2.5 MB (0.05 s).
- **D3**: `sum(quantity)`: CSV 0.145 s, Parquet 0.004 s. `SELECT *`: CSV 0.842 s, Parquet 0.733 s.
- **D4**: one file: `Total Files Read: 1`; partitioned by category: `Scanning Files: 1/24`.
- **E**: version 0 (194 rows) -> `UPDATE` of 5 laptops (version 1) -> append of 3 products with the
  new column `stock`, `schema_mode="merge"` (version 2, 197 rows, old rows `NaN`). Version 0 still
  had the old laptop prices (1999.99, …). History: `0 WRITE`, `1 UPDATE category = 'laptops'`,
  `2 WRITE`; three JSON files in `_delta_log/`.
- **F** (Databricks Free Edition, in the browser): `products.parquet` (194 products, written from
  today's raw pages) uploaded to the volume `lab06`; the Delta table `products` created from it with
  `read_files`: 194 products in **24 categories** (kitchen-accessories 30, groceries 27,
  sports-accessories 17, smartphones 16, mobile-accessories 14, …, skin-care / tablets /
  womens-jewellery 3; laptops 5). Then the laptops were updated by 10 %.
  `DESCRIBE HISTORY products` listed, newest first:

  | version | operation | operationParameters (part) |
  |---|---|---|
  | 1 | `UPDATE` | `predicate: (category = laptops)` |
  | 0 | `CREATE TABLE AS SELECT` | managed table, `delta.parquet.compression.codec: zstd`, `delta.enableDeletionVectors: true` |

  Databricks chose **zstd** for the table's Parquet files on its own, the codec D2 pointed to. With
  deletion vectors on, an `UPDATE` marks the old rows as deleted instead of rewriting their file.
  `VERSION AS OF 0` still returned the old laptop prices, the same as version 0 in E4:

  | title | price |
  |---|---|
  | Apple MacBook Pro 14 Inch Space Grey | 1999.99 |
  | Asus Zenbook Pro Dual Screen Laptop | 1799.99 |
  | Huawei Matebook X Pro | 1399.99 |
  | Lenovo Yoga 920 | 1099.99 |
  | New DELL XPS 13 9300 Laptop | 1499.99 |

## Answers

1. **Part B, one changed price.** The object was not edited: an object store has no "change one
   byte". The whole page was uploaded again under the same key and **replaced** the object (new
   ETag, new size 46,668 bytes, new version ID). Because versioning was on, the bucket **kept the
   first object whole** as an older version, and `get_object(..., VersionId=oldest)` still returned
   the old price 9.99.
2. **Format and codec for the silver zone: Parquet with zstd** (snappy is a fine default too).
   Parquet was 3.4 MB against 48.6 MB of CSV and 116.6 MB of JSON (D1), and a one-column query was
   about 36 times faster than on the CSV (0.004 s against 0.145 s, D3): analytical queries read a
   few columns, and Parquet reads only those. zstd reached gzip's size (2.5 against 2.4 MB) at
   snappy's write speed (0.05 s against gzip's 0.16 s, D2). Partitioning by a column that queries
   filter on (category here, the date in the project) lets a query skip folders (1 of 24 in D4).
3. **What Delta adds to a folder of Parquet files: a transaction log** (`_delta_log/`, one JSON
   file per version) that says which files make up which version. That gives atomic writes (a
   failed write is never half a table), versions and history, and schema enforcement. Two things
   from Part E a plain folder could not do safely: **the in-place `UPDATE`** of the laptop prices as
   one transaction (E2), and **time travel**, reading version 0 after the update (E4). Schema
   evolution with `merge` (E3) is a third: a plain folder would just hold files with different
   schemas.
