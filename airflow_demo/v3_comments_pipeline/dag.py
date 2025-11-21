from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from pipeline import fetch_comments, export_suspicious_comments


"""
Task 3: Create dag "v3_comments_pipeline". Set start date to yesterday.
The dag should run daily at midnight (cron schedule: "0 0 * * *")
"""


with DAG(
    dag_id="v3_comments_pipeline",
    start_date=datetime.now() - timedelta(days=1),
    schedule="0 0 * * *",
    catchup=False,
) as dag:

    task_fetch = PythonOperator(
        task_id="fetch_comments",
        python_callable=fetch_comments,
    )

    task_export = PythonOperator(
        task_id="export_suspicious_comments",
        python_callable=export_suspicious_comments,
    )

    # Dependency: first fetch, then export
    task_fetch >> task_export
