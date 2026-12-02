"""Print the EXPLAIN evidence used in docs/QUERY_RESULTS.md (run against the real database).

    python scripts/explain_evidence.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import duckdb  # noqa: E402

from cfpb_pipeline.config import Settings  # noqa: E402
from cfpb_pipeline.parquet import current_export, dataset_root, parquet_glob  # noqa: E402
from cfpb_pipeline.serving import QUERY_DIR, explain  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8")
settings = Settings.from_env()
con = duckdb.connect(str(settings.db_path), read_only=True)
q3 = QUERY_DIR / "03_company_response_analysis.sql"

print("=== EXPLAIN Q3 (marts) ===")
print(explain(con, q3))
print("=== EXPLAIN ANALYZE Q3 (marts) ===")
print(explain(con, q3, analyze=True))

glob = parquet_glob(current_export(dataset_root(settings.data_dir)))
pq_sql = f"""SELECT product, count(*) AS complaints
FROM read_parquet('{glob}', hive_partitioning = true)
WHERE received_month = '2026-10' AND issue = 'Fraud or scam'
GROUP BY product"""
print("=== EXPLAIN ANALYZE, Parquet with a received_month filter ===")
print(pq_sql)
print("\n".join(r[-1] for r in con.execute("EXPLAIN ANALYZE " + pq_sql).fetchall()))

for label, sql in [("parquet, one month", pq_sql),
                   ("parquet, all months", pq_sql.replace("received_month = '2026-10' AND ", "")),
                   ("marts, one month", """SELECT p.product, count(*) FROM marts.fact_complaint f
                       JOIN marts.dim_product_issue p USING (product_issue_key)
                       WHERE f.received_month = '2026-10' AND p.issue = 'Fraud or scam' GROUP BY 1""")]:
    con.execute(sql).fetchall()  # warm-up
    t = time.perf_counter()
    for _ in range(5):
        rows = con.execute(sql).fetchall()
    print(f"timing {label}: {(time.perf_counter() - t) / 5 * 1000:.1f} ms avg of 5, result {sorted(rows)}")
