# ✏️ YOUR TURN: 8 places to fill in, marked TODO 1 to TODO 8. Then run the cell.
"""Lab 05, Part E - Airflow 101: every day, the carts and their customers, from the API to the lake.

start -> get_users ---------------------------------------------> cleanup -> end
      -> get_carts -> get_user_info -> save_complete_carts ----/
"""
import json                                         # reads and writes JSON
import logging                                      # log lines show up in the task's log, in the UI
import time                                         # a short pause between two requests
from datetime import datetime, timedelta            # the dates of the schedule

import boto3                                        # the AWS SDK - here the simulated S3
import requests                                     # HTTP requests to the API
from airflow.providers.standard.operators.empty import EmptyOperator    # a task that does nothing
from airflow.providers.standard.operators.python import PythonOperator  # a task that calls a function
from airflow.sdk import DAG                         # the DAG itself

RAW_DATA_BUCKET = "aie335-123456789012-data-lake"   # ✏️ TODO 1: the bucket Terraform made (B9)
API = "https://dummyjson.com"                       # the source system, as in Labs 01 and 02

client = boto3.client("s3")                         # address and keys come from the environment (.env)
logger = logging.getLogger(__name__)

with DAG(
    dag_id="carts_daily",
    start_date=datetime(2026, 11, 12) - timedelta(days=7),   # ✏️ TODO 2: a week before 12.11.2026
    end_date=datetime(2026, 11, 12),                # ... and no run after today
    schedule="@daily",                              # once a day, at midnight (UTC)
    catchup=True,                                   # run every day since start_date that was missed
    max_active_runs=1,                              # one day after the other
    tags=["lab05"],
) as dag:

    start_task = EmptyOperator(task_id="start")

    def get_users(**context):
        """All users (a few fields) -> landing/users/<date>/users_<date>.json."""
        ds = context["ds"]                          # the run's logical date as text: "2026-11-05"
        response = requests.get(f"{API}/users", timeout=10,
                                params={"limit": 0, "select": "id,firstName,lastName,age,gender"})
        assert response.status_code == 200, response.reason      # stop, with the reason, unless 200 OK
        key = f"landing/users/{ds}/users_{ds}.json"
        client.put_object(Bucket=RAW_DATA_BUCKET, Key=key, Body=response.content)   # ✏️ TODO 3
        logger.info("saved s3://%s/%s", RAW_DATA_BUCKET, key)

    get_users_task = PythonOperator(
        task_id="get_users",
        python_callable=get_users,
        retries=3,                                  # a failed try is repeated up to three times
        retry_delay=timedelta(seconds=1),
    )

    def get_carts(**context):
        """The carts of the day -> landing/carts/<date>/carts_<date>.json."""
        ds = context["ds"]
        # the API has no dates, so we pretend: on day d of the month the shop had page d % 10 of the carts
        day = context["logical_date"].day
        response = requests.get(f"{API}/carts", params={"limit": 20, "skip": 20 * (day % 10)}, timeout=10)
        assert response.status_code == 200, response.reason
        key = f"landing/carts/{ds}/carts_{ds}.json"
        client.put_object(Bucket=RAW_DATA_BUCKET, Key=key, Body=response.content)
        logger.info("saved s3://%s/%s", RAW_DATA_BUCKET, key)

    get_carts_task = PythonOperator(
        task_id="get_carts",
        python_callable=get_carts,
        retries=3,
        retry_delay=timedelta(seconds=1),
    )

    def get_carts_dict(ds: str) -> list[dict]:
        """Helper: the carts of one day, read back from the lake as a list of dictionaries."""
        key = f"landing/carts/{ds}/carts_{ds}.json"
        obj = client.get_object(Bucket=RAW_DATA_BUCKET, Key=key)   # ✏️ TODO 4: the file, from S3
        return json.loads(obj["Body"].read())["carts"]             # its text -> Python

    def get_user_info(**context):
        """The customer of every cart, one request per customer -> landing/user_info/<date>/."""
        ds = context["ds"]
        carts = get_carts_dict(ds)
        user_ids = sorted({cart["userId"] for cart in carts})       # a set: each customer once
        user_info = []
        for user_id in user_ids:
            response = requests.get(f"{API}/users/{user_id}", timeout=10,
                                    params={"select": "id,firstName,lastName,age,gender"})
            assert response.status_code == 200, response.reason
            user_info.append(response.json())
            time.sleep(0.1)                         # a polite client
        key = f"landing/user_info/{ds}/user_info_{ds}.json"
        client.put_object(Bucket=RAW_DATA_BUCKET, Key=key, Body=json.dumps(user_info))
        logger.info("saved %d users to s3://%s/%s", len(user_info), RAW_DATA_BUCKET, key)

    get_user_info_task = PythonOperator(task_id="get_user_info", python_callable=get_user_info)   # ✏️ TODO 5

    def save_complete_carts(**context):
        """Each cart together with its customer, in one record -> landing/complete_carts/<date>/."""
        ds = context["ds"]
        carts = get_carts_dict(ds)
        obj = client.get_object(Bucket=RAW_DATA_BUCKET, Key=f"landing/user_info/{ds}/user_info_{ds}.json")
        users = {user["id"]: user for user in json.loads(obj["Body"].read())}   # id -> user
        complete = [{**cart, "user": users[cart["userId"]]} for cart in carts]  # the cart, plus "user"
        key = f"landing/complete_carts/{ds}/complete_carts_{ds}.json"
        client.put_object(Bucket=RAW_DATA_BUCKET, Key=key, Body=json.dumps(complete))
        logger.info("saved %d complete carts to s3://%s/%s", len(complete), RAW_DATA_BUCKET, key)

    save_complete_carts_task = PythonOperator(task_id="save_complete_carts",
                                              python_callable=save_complete_carts)

    def clean_up_intermediate_info(**context):
        """The two intermediate files are not needed any more."""
        ds = context["ds"]
        client.delete_object(Bucket=RAW_DATA_BUCKET, Key=f"landing/carts/{ds}/carts_{ds}.json")
        client.delete_object(Bucket=RAW_DATA_BUCKET, Key=f"landing/user_info/{ds}/user_info_{ds}.json")   # ✏️ TODO 6

    cleanup_task = PythonOperator(task_id="cleanup", python_callable=clean_up_intermediate_info)

    end_task = EmptyOperator(task_id="end")   # ✏️ TODO 7

    # ✏️ TODO 8: the dependencies of the diagram at the top of the file
    start_task >> [get_users_task, get_carts_task]
    get_carts_task >> get_user_info_task >> save_complete_carts_task
    [get_users_task, save_complete_carts_task] >> cleanup_task
    cleanup_task >> end_task
