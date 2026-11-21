# ✏️ YOUR TURN: 3 places to fill in, marked TODO 1 to TODO 3. Then run the cell.
"""Lab 05, Part G - every day: API -> bronze -> silver, a quality gate, the warehouse, publish or notify."""
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG, TaskGroup, task       # task: the TaskFlow decorator

from lake_tasks import SOURCES, bronze_to_silver, extract_to_bronze, notify_valid_records
from quality_tasks import build_warehouse, check_quality, is_publishable, notify, publish

BUCKET = "{{ var.value.data_lake_bucket }}"
PARTITION = '{{ macros.ds_format(ds, "%Y-%m-%d", "%Y/%m/%d") }}'

with DAG(
    dag_id="lake_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["lab05"],
) as dag:

    start_task = EmptyOperator(task_id="start")

    groups = []
    for source in SOURCES:
        with TaskGroup(group_id=source) as group:
            extract = PythonOperator(
                task_id=f"extract_{source}",
                python_callable=extract_to_bronze,
                op_kwargs={"source": source, "bucket": BUCKET,
                           "key": f"bronze/{PARTITION}/{source}.json"},
            )
            transform = PythonOperator(
                task_id=f"transform_{source}",
                python_callable=bronze_to_silver,
                op_kwargs={"source": source, "bucket": BUCKET,
                           "source_key": f"bronze/{PARTITION}/{source}.json",
                           "target_key": f"silver/{PARTITION}/{source}.parquet"},
            )
            extract >> transform
        groups.append(group)

    notification_task = PythonOperator(
        task_id="notification",
        python_callable=notify_valid_records,
        op_kwargs={"sources": list(SOURCES)},
    )

    quality_task = PythonOperator(
        task_id="data_quality",
        python_callable=check_quality,
        op_kwargs={"bucket": BUCKET, "partition": PARTITION},
    )

    # TaskFlow: the function becomes a task; what it returns goes to XCom
    warehouse_task = task(build_warehouse)(bucket=BUCKET, partition=PARTITION)

    branch_task = BranchPythonOperator(
        task_id="is_publishable",
        python_callable=is_publishable,   # ✏️ TODO 1: the function that chooses the branch
        op_kwargs={"bucket": BUCKET},
    )

    publish_task = PythonOperator(
        task_id="publish",
        python_callable=publish,
        op_kwargs={"bucket": BUCKET, "partition": PARTITION},
    )

    notify_task = PythonOperator(task_id="notify", python_callable=notify)

    # one of publish / notify is always skipped: end must run anyway
    end_task = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")   # ✏️ TODO 2

    start_task >> groups >> notification_task >> quality_task >> warehouse_task >> branch_task   # ✏️ TODO 3
    branch_task >> [publish_task, notify_task] >> end_task
