"""Airflow DAG for the hourly realtime pipeline: Silver, then Gold."""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from module.silver_realtime_transformation import transform_silver_realtime
from module.gold_transformation import (
    build_gold_route_daily_trips,
    build_gold_fact_trip,
    build_gold_fact_stop_arrival,
    build_gold_route_daily_occupancy,
    build_gold_route_daily_delay,
)

with DAG(
    "realtime_hourly_pipeline",
    schedule_interval="0 * * * *",
    # First hour this DAG processes, in Sydney time, e.g. "2026-12-04T01:00".
    # Set per environment in .env. Catch-up creates one run per hour from
    # here, so do not set this earlier than the Bronze data, or those runs
    # fail with no files.
    start_date=pendulum.parse(
        os.environ["REALTIME_PIPELINE_START_DATE"],
        tz="Australia/Sydney",
    ),
    # Run every missed hour after downtime, one hour at a time, oldest first.
    catchup=True,
    max_active_runs=1,
    # One task at a time, so the Gold tasks run one after another and never
    # use memory at the same time as each other or as Silver.
    # The tasks also use the heavy_tasks pool (1 slot), shared with the ML
    # DAG, so they never run at the same time as an ML task either.
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=60),
) as dag:

    silver_realtime_transformation_task = PythonOperator(
        task_id="silver_realtime_transformation",
        python_callable=transform_silver_realtime,
        pool="heavy_tasks",
    )

    gold_route_daily_trips_task = PythonOperator(
        task_id="gold_route_daily_trips",
        python_callable=build_gold_route_daily_trips,
        pool="heavy_tasks",
    )

    gold_route_daily_occupancy_task = PythonOperator(
        task_id="gold_route_daily_occupancy",
        python_callable=build_gold_route_daily_occupancy,
        pool="heavy_tasks",
    )

    gold_route_daily_delay_task = PythonOperator(
        task_id="gold_route_daily_delay",
        python_callable=build_gold_route_daily_delay,
        pool="heavy_tasks",
    )

    gold_fact_trip_task = PythonOperator(
        task_id="gold_fact_trip",
        python_callable=build_gold_fact_trip,
        pool="heavy_tasks",
    )

    gold_fact_stop_arrival_task = PythonOperator(
        task_id="gold_fact_stop_arrival",
        python_callable=build_gold_fact_stop_arrival,
        pool="heavy_tasks",
    )

    # Each Gold task needs only Silver to succeed, so one Gold failure does
    # not stop the others. If Silver fails, no Gold task runs.
    silver_realtime_transformation_task >> [
        gold_route_daily_trips_task,
        gold_route_daily_occupancy_task,
        gold_route_daily_delay_task,
        gold_fact_trip_task,
        gold_fact_stop_arrival_task,
    ]
