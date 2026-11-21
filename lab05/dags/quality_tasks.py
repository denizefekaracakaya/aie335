# ✏️ YOUR TURN: 2 places to fill in, marked TODO 1 to TODO 2. Then run the cell.
"""Lab 05, Part G - the quality gate: check the silver data, build the warehouse, publish or notify."""
import io                                           # files in memory
import json                                         # the small gold/latest.json file
from pathlib import Path                            # where lab05/ is

import boto3                                        # the simulated S3
import duckdb                                       # the warehouse, as in Labs 01 and 02
import pandas as pd                                 # tables in Python

LAB05 = Path(__file__).resolve().parents[1]         # dags/.. = lab05/
WAREHOUSE = LAB05 / "aie335.duckdb"
TOLERANCE = 0.05                                    # revenue may move 5 % from the published baseline
BASELINE_DAYS = 7                                   # H2: the baseline is the average of the last 7 published days

REVENUE_SQL = """
CREATE OR REPLACE TABLE revenue_by_category AS
SELECT
    p.category,
    count(DISTINCT i.id)                    AS carts,
    sum(i.item_quantity)                    AS items_sold,
    round(sum(i.item_total), 2)             AS revenue,
    round(sum(i.item_discountedTotal), 2)   AS revenue_after_discount
FROM silver_cart_items AS i
JOIN silver_products AS p ON p.id = i.item_id
GROUP BY p.category
ORDER BY revenue_after_discount DESC
"""


def read_silver(bucket: str, key: str) -> pd.DataFrame:
    """One silver Parquet file from the lake, as a DataFrame."""
    body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    return pd.read_parquet(io.BytesIO(body))


def check_quality(bucket: str, partition: str, **context):
    """The products of the day against the expectation suite of Part C; fail the task if they miss."""
    import great_expectations as gx                 # imported here: a big library, only this task needs it
    from great_expectations.core.run_identifier import RunIdentifier

    products = read_silver(bucket, f"silver/{partition}/products.parquet")
    gx_context = gx.get_context(mode="file", project_root_dir=LAB05)      # lab05/gx/, from Part C
    checkpoint = gx_context.checkpoints.get("products_checkpoint")   # ✏️ TODO 1
    result = checkpoint.run(batch_parameters={"dataframe": products},
                            run_id=RunIdentifier(run_name=f"lake_pipeline {context['ds']}"))
    if not result.success:
        raise ValueError(f"data quality: silver/{partition}/products.parquet fails the suite - see Data Docs")
    print(f"data quality: {len(products)} products pass the suite")


def build_warehouse(bucket: str, partition: str) -> float:
    """Silver -> warehouse tables -> revenue by category. Returns the total revenue (-> XCom)."""
    items = read_silver(bucket, f"silver/{partition}/carts.parquet")
    products = read_silver(bucket, f"silver/{partition}/products.parquet")
    with duckdb.connect(str(WAREHOUSE)) as con:     # with: the file is closed at the end
        con.register("items_df", items)             # a DataFrame, visible to SQL by this name
        con.register("products_df", products)
        con.execute("CREATE OR REPLACE TABLE silver_cart_items AS SELECT * FROM items_df")
        con.execute("CREATE OR REPLACE TABLE silver_products AS SELECT * FROM products_df")
        con.execute(REVENUE_SQL)
        revenue = con.execute("SELECT round(sum(revenue_after_discount), 2) FROM revenue_by_category").fetchone()[0]
    print(f"warehouse: revenue after discount {revenue}")
    return revenue


def published_history(s3, bucket: str) -> dict:
    """H2: {date: revenue} of every published day (gold/history.json); falls back to gold/latest.json."""
    for key in ("gold/history.json", "gold/latest.json"):
        try:
            data = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
        except s3.exceptions.NoSuchKey:
            continue
        return data if key == "gold/history.json" else {data["date"]: data["revenue"]}
    return {}


def is_publishable(bucket: str, **context) -> str:
    """The branch: 'publish' if today's revenue is close to the published baseline, else 'notify'."""
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")   # what build_warehouse returned
    s3 = boto3.client("s3")
    history = published_history(s3, bucket)
    if not history:                                 # nothing published yet: nothing to compare with
        print("no published day yet")
        return "publish"
    last_days = [history[d] for d in sorted(history)[-BASELINE_DAYS:]]   # H2: the last 7 published days
    baseline = sum(last_days) / len(last_days)
    change = abs(revenue - baseline) / baseline
    context["ti"].xcom_push(key="revenue_change", value=round(change * 100, 2))   # for notify (H2)
    print(f"revenue {revenue}, baseline {baseline:.2f} (average of {len(last_days)} published days): "
          f"change {change:.1%}")
    if change <= TOLERANCE:                         # ✏️ TODO 2
        return "publish"
    return "notify"


def publish(bucket: str, partition: str, **context):
    """SERVE: the result table as CSV in the gold zone, and the day's revenue in gold/latest.json."""
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        table = con.sql("SELECT * FROM revenue_by_category").df()
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")
    s3 = boto3.client("s3")
    key = f"gold/{partition}/revenue_by_category.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=table.to_csv(index=False))
    s3.put_object(Bucket=bucket, Key="gold/latest.json",
                  Body=json.dumps({"date": context["ds"], "revenue": revenue}))
    history = published_history(s3, bucket)         # H2: one entry per day - a re-run replaces it
    history[context["ds"]] = revenue
    s3.put_object(Bucket=bucket, Key="gold/history.json", Body=json.dumps(history, sort_keys=True))
    print(f"published s3://{bucket}/{key}")


def notify(**context):
    """Low-quality data is worse than no data: do not publish, tell a person - and a metric (H2)."""
    revenue = context["ti"].xcom_pull(task_ids="build_warehouse")
    change = context["ti"].xcom_pull(task_ids="is_publishable", key="revenue_change")
    boto3.client("cloudwatch").put_metric_data(     # H2: monitoring - an alarm could watch this metric
        Namespace="AIE335/lab05",
        MetricData=[{"MetricName": "revenue_change", "Value": float(change), "Unit": "Percent",
                     "Dimensions": [{"Name": "dag", "Value": "lake_pipeline"}]}],
    )
    print(f"NOT PUBLISHED - revenue {revenue} is {change} % away from the published baseline. "
          "Someone must look at the source before the dashboard is updated.")
