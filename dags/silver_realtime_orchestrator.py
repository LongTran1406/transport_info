"""Airflow DAG for silver real-time transformation."""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from module.silver_realtime_transformation import transform_silver_realtime

with DAG(
    "silver_realtime_transformation",
    schedule_interval="0 * * * *",
    # First hour of continuous Bronze realtime data on this server,
    # in Sydney time, e.g. "2026-12-04T01:00". Set per environment in .env.
    # Catch-up creates one run per hour from here, so do not set this
    # earlier than the Bronze data, or those runs fail with no files.
    start_date=pendulum.parse(
        os.environ["SILVER_REALTIME_START_DATE"],
        tz="Australia/Sydney",
    ),
    # Run every missed hour after downtime, one hour at a time, oldest first.
    catchup=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
) as dag:

    silver_realtime_transformation_task = PythonOperator(
        task_id="silver_realtime_transformation",
        python_callable=transform_silver_realtime,
    )