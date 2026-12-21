"""Airflow DAG for the daily ML dataset: arrival-delay labels and training set per service day."""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

from module.ml_dataset import build_ml_training_set, build_stop_arrival_labels


def hourly_runs_for_service_day(logical_date, **_) -> list:
    """
    List the hourly pipeline runs that must finish before one day's labels
    can be built.

    Why this is needed:
        The labels for a day use every GPS reading of that day's bus trips.
        Those readings are cleaned by the hourly DAG
        (realtime_hourly_pipeline), one hour of data per run. The sensor
        in this DAG calls this function to get the list of hourly runs to
        wait for, and starts the labels task only when all of them have
        succeeded.

    Which hours:
        A trip belongs to the day it is scheduled on (its "service day"),
        even if it finishes after midnight. Night buses of 19 Dec run
        until about 05:45 on 20 Dec. So building 19 Dec needs the hours
        from 19 Dec 00:00 to 20 Dec 06:00: 30 hourly runs.

    Input:
        logical_date: the date Airflow gives this run. Airflow names a
        daily run after the day it covers, not the day it runs on: the run
        that starts on 20 Dec at 06:00 gets logical_date 19 Dec 06:00, and
        builds 19 Dec.

    Output:
        30 timestamps, one per hourly run, each being the hour that run
        started processing. The hourly DAG names its runs this way, so
        "20 Dec 05:00" means the run that processed 05:00 to 06:00.
        For 19 Dec:
            19 Dec 00:00, 19 Dec 01:00, ..., 19 Dec 23:00,
            20 Dec 00:00, ..., 20 Dec 05:00
        (Sydney time, returned in UTC because Airflow stores runs in UTC.)
    """

    service_date = logical_date.in_timezone("Australia/Sydney").date()
    next_date = service_date + timedelta(days=1)

    first_hour = pendulum.datetime(
        service_date.year, service_date.month, service_date.day,
        tz="Australia/Sydney",
    ).in_timezone("UTC")

    last_hour = pendulum.datetime(
        next_date.year, next_date.month, next_date.day, 5,
        tz="Australia/Sydney",
    ).in_timezone("UTC")

    # Step in UTC, so a daylight-saving change that night gives the right
    # number of hours.
    hours = []
    current = first_hour

    while current <= last_hour:
        hours.append(current)
        current = current.add(hours=1)

    return hours


with DAG(
    "ml_daily_pipeline",
    schedule_interval="0 6 * * *",
    # First service day to build, at 06:00 Sydney, e.g. "2026-12-19T06:00".
    # Set per environment in .env. The run for day D starts at 06:00 on D+1.
    # Do not set it before the first run of realtime_hourly_pipeline, or the
    # sensor waits for hourly runs that do not exist.
    start_date=pendulum.parse(
        os.environ["ML_PIPELINE_START_DATE"],
        tz="Australia/Sydney",
    ),
    # Build every missed day after downtime, one day at a time, oldest first.
    catchup=True,
    max_active_runs=1,
    # Longer than the sensor timeout below.
    dagrun_timeout=timedelta(hours=13),
) as dag:

    # Wait until Silver has every hour of the service day, so the day is
    # built once from complete data. If any of those hours failed, fail
    # here instead of building a day with a gap.
    wait_for_realtime_hourly_pipeline_task = ExternalTaskSensor(
        task_id="wait_for_realtime_hourly_pipeline",
        external_dag_id="realtime_hourly_pipeline",
        external_task_id=None,
        execution_date_fn=hourly_runs_for_service_day,
        allowed_states=["success"],
        failed_states=["failed"],
        check_existence=True,
        # Free the worker slot between checks.
        mode="reschedule",
        poke_interval=300,
        timeout=timedelta(hours=12).total_seconds(),
    )

    stop_arrival_labels_task = PythonOperator(
        task_id="stop_arrival_labels",
        python_callable=build_stop_arrival_labels,
        # Shared with the hourly DAG's tasks, so heavy tasks run one at a
        # time across both DAGs.
        pool="heavy_tasks",
    )

    # Needs the day's labels, so it runs after them.
    ml_training_set_task = PythonOperator(
        task_id="ml_training_set",
        python_callable=build_ml_training_set,
        pool="heavy_tasks",
    )

    (
        wait_for_realtime_hourly_pipeline_task
        >> stop_arrival_labels_task
        >> ml_training_set_task
    )
