"""Airflow DAG for silver schedule transformation and Gold dimensions."""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from module.silver_schedule_transformation import transform_silver_schedule
from module.gold_transformation import build_gold_dimensions

with DAG(
    "silver_schedule_transformation",
    schedule_interval="0 6 * * *",
    # Start of the first daily interval (06:00 Sydney) that contains a Bronze
    # schedule ZIP on this server, e.g. "2026-12-03T06:00". Set per
    # environment in .env. Catch-up creates one run per day from here, so do
    # not set this earlier than the Bronze data, or those runs fail with no ZIP.
    start_date=pendulum.parse(
        os.environ["SILVER_SCHEDULE_START_DATE"],
        tz="Australia/Sydney",
    ),
    # Run every missed day after downtime, one day at a time, oldest first.
    catchup=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
) as dag:

    silver_schedule_transformation_task = PythonOperator(
        task_id="silver_schedule_transformation",
        python_callable=transform_silver_schedule,
    )

    gold_dimensions_task = PythonOperator(
        task_id="gold_dimensions",
        python_callable=build_gold_dimensions,
    )

    # The dimensions are built from the schedule tables Silver just wrote.
    # If Silver fails, they keep yesterday's values.
    silver_schedule_transformation_task >> gold_dimensions_task
