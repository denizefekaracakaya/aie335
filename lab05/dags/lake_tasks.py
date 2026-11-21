# ✏️ YOUR TURN: 3 places to fill in, marked TODO 1 to TODO 3. Then run the cell.
"""Lab 05, Part F - what the lake pipeline's tasks do: plain Python functions.

The DAG (lake_pipeline.py) only says WHEN and IN WHICH ORDER; the work is here, so it can be tested
without Airflow (tests/test_lake_tasks.py).
"""
import io                                           # a file in memory
import json                                         # reads the API's answer

import boto3                                        # the simulated S3
import pandas as pd                                 # tables in Python
import requests                                     # HTTP requests

API = "https://dummyjson.com"

# what we extract: source -> the fields we ask for (None = all), as in Lab 02
SOURCES = {
    "carts": None,
    "products": "id,title,category,price,rating,stock",
    "users": "id,firstName,lastName,age,gender",
}

# how a source's nested JSON becomes a table: carts -> one row per product in a cart
FLATTEN = {
    "carts": {"record_path": "products", "meta": ["id", "userId"], "record_prefix": "item_"},
}


def extract_to_bronze(source: str, bucket: str, key: str, **context):
    """EXTRACT + LOAD: the whole source, untouched, into the bronze zone."""
    params = {"limit": 0}                           # limit=0: every row in one answer
    if SOURCES[source]:
        params["select"] = SOURCES[source]          # only the fields we need
    response = requests.get(f"{API}/{source}", params=params, timeout=10)
    response.raise_for_status()                     # an error for anything but 2xx
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=response.content)
    print(f"bronze: s3://{bucket}/{key}")


def clean(rows: list[dict], source: str) -> pd.DataFrame:
    """The rows of one source as a clean table: flattened, no missing values, no duplicates."""
    df = pd.json_normalize(rows, **FLATTEN.get(source, {}))    # nested JSON -> columns
    return df.dropna().drop_duplicates()   # ✏️ TODO 1: no missing values, no duplicate rows


def bronze_to_silver(source: str, bucket: str, source_key: str, target_key: str, **context):
    """TRANSFORM: bronze JSON -> a clean silver Parquet file; tell XCom how many rows are valid."""
    s3 = boto3.client("s3")
    answer = json.loads(s3.get_object(Bucket=bucket, Key=source_key)["Body"].read())
    df = clean(answer[source], source)
    buffer = io.BytesIO()                           # write the Parquet file in memory ...
    df.to_parquet(buffer, index=False)
    s3.put_object(Bucket=bucket, Key=target_key, Body=buffer.getvalue())   # ... then to S3
    context["ti"].xcom_push(key="valid_records", value=len(df))   # ✏️ TODO 2: a small value: XCom
    print(f"silver: s3://{bucket}/{target_key} ({len(df)} rows)")


def notify_valid_records(sources: list[str], **context):
    """Read every source's count from XCom and report it."""
    for source in sources:
        valid = context["ti"].xcom_pull(task_ids=f"{source}.transform_{source}", key="valid_records")   # ✏️ TODO 3
        print(f"valid records in {source}: {valid}")
