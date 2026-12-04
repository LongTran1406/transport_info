"""Airflow DAG for silver schedule transformation."""

from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from module.silver_schedule_transformation import transform_silver_schedule

with DAG(
    "silver_schedule_transformation",
    schedule_interval="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Australia/Sydney"),
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
) as dag:

    silver_schedule_transformation_task = PythonOperator(
        task_id="silver_schedule_transformation",
        python_callable=transform_silver_schedule,
    )