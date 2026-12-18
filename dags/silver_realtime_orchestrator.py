"""Airflow DAG for silver real-time transformation."""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from module.silver_realtime_transformation import transform_silver_realtime
from module.gold_transformation import (
    build_gold_route_daily_trips,
    build_gold_route_daily_occupancy,
    build_gold_route_daily_delay,
)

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
    # One task at a time, so the Gold tasks run one after another and never
    # use memory at the same time as each other or as Silver.
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=60),
) as dag:

    silver_realtime_transformation_task = PythonOperator(
        task_id="silver_realtime_transformation",
        python_callable=transform_silver_realtime,
    )

    gold_route_daily_trips_task = PythonOperator(
        task_id="gold_route_daily_trips",
        python_callable=build_gold_route_daily_trips,
    )

    gold_route_daily_occupancy_task = PythonOperator(
        task_id="gold_route_daily_occupancy",
        python_callable=build_gold_route_daily_occupancy,
    )

    gold_route_daily_delay_task = PythonOperator(
        task_id="gold_route_daily_delay",
        python_callable=build_gold_route_daily_delay,
    )

    # Each Gold task needs only Silver to succeed, so one Gold failure does
    # not stop the other two. If Silver fails, no Gold task runs.
    silver_realtime_transformation_task >> [
        gold_route_daily_trips_task,
        gold_route_daily_occupancy_task,
        gold_route_daily_delay_task,
    ]
