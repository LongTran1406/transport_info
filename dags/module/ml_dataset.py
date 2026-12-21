"""ML dataset: daily tables for training the arrival-delay model."""

import os
import io
import logging
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import polars as pl
from minio import Minio
from airflow.operators.python import get_current_context

from module.src.ml.stop_arrival_labels import transform_stop_arrival_labels
from module.src.ml.training_set import transform_ml_training_set
from module.src.utils.schedule_run import select_schedule_run_id

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# MinIO client
# Copied from gold_transformation.py for now, so the ML code does not depend
# on the BI module.
minio_client = Minio(
    "minio:9000",
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False
)

SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"
VEHICLE_POSITIONS_PREFIX = "gtfs/realtime/vehicle_positions/"
SCHEDULE_PREFIX = "gtfs/schedule/"
STOP_ARRIVAL_LABELS_TABLE = "stop_arrival_labels"
ML_TRAINING_SET_TABLE = "ml_training_set"

SYDNEY = ZoneInfo("Australia/Sydney")


def write_parquet_to_minio(
    df: pl.DataFrame,
    bucket: str,
    object_name: str,
) -> None:
    """Write a Polars DataFrame to MinIO as a Parquet file."""

    buffer = io.BytesIO()
    df.write_parquet(buffer)
    buffer.seek(0)

    minio_client.put_object(
        bucket,
        object_name,
        buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream",
    )

    logger.info(
        "Uploaded %s rows to s3://%s/%s",
        df.height,
        bucket,
        object_name,
    )


def read_parquet_from_minio(
    bucket: str,
    object_name: str,
    columns: list[str] | None = None,
) -> pl.DataFrame:
    """Read a Parquet file from MinIO into a Polars DataFrame."""

    response = minio_client.get_object(bucket, object_name)

    try:
        return pl.read_parquet(
            io.BytesIO(response.read()),
            columns=columns,
        )

    finally:
        response.close()
        response.release_conn()


def read_vehicle_positions_for_day(
    service_date: date,
    columns: list[str],
) -> pl.DataFrame:
    """
    Read the Silver vehicle_positions records of one Sydney service day.

    Silver is split by UTC date and hour. A Sydney service day starts the
    UTC day before, and its trips can run past the next midnight, so the
    UTC dates service_date - 1 to service_date + 1 are read, and only rows
    whose start_date is the service day are kept.

    Example:
        Input:
            service_date = date(2026, 12, 6)
            columns = ["start_date", "route_id", "trip_id"]

        Folders listed (UTC dates):
            gtfs/realtime/vehicle_positions/date=2026-12-05/
            gtfs/realtime/vehicle_positions/date=2026-12-06/
            gtfs/realtime/vehicle_positions/date=2026-12-07/

        Each hour file found, e.g.
            date=2026-12-05/hour=13/vehicle_positions.parquet
        holds rows of two service days around Sydney midnight:
            start_date  route_id  trip_id
            2026-12-05  2509_333  2715904   <- dropped
            2026-12-06  2508_B1   2689112   <- kept

        Output: one DataFrame with only the 2026-12-06 rows from every
        hour file, and only the requested columns:
            start_date  route_id  trip_id
            2026-12-06  2508_B1   2689112
            2026-12-06  2504_610X 2690441
            ...
    """

    day_dfs = []
    hours_read = 0

    for day_offset in (-1, 0, 1):

        utc_date = service_date + timedelta(days=day_offset)

        # Example prefix:
        # gtfs/realtime/vehicle_positions/date=2026-12-04/
        objects = minio_client.list_objects(
            SILVER_BUCKET,
            prefix=f"{VEHICLE_POSITIONS_PREFIX}date={utc_date:%Y-%m-%d}/",
            recursive=True
        )

        for obj in objects:

            if not obj.object_name.endswith("/vehicle_positions.parquet"):
                continue

            hour_df = read_parquet_from_minio(
                SILVER_BUCKET,
                obj.object_name,
                columns=columns,
            )

            hours_read += 1

            # Filter each hour as it is read, so only this day's rows are
            # kept in memory.
            day_dfs.append(
                hour_df.filter(pl.col("start_date") == service_date)
            )

    logger.info(
        "Read %d Silver vehicle_positions hour files for service_date %s",
        hours_read,
        service_date,
    )

    if not day_dfs:
        raise FileNotFoundError(
            f"No Silver vehicle_positions files around service_date {service_date}."
        )

    # Some hours have a column that is all null, typed Null instead of its
    # real type, so allow types to be widened when combining.
    vehicle_positions_df = pl.concat(day_dfs, how="vertical_relaxed")

    logger.info(
        "Loaded %d vehicle_positions rows for service_date %s",
        vehicle_positions_df.height,
        service_date,
    )

    return vehicle_positions_df


def get_service_date() -> date:
    """
    Return the service day this run builds.

    Airflow names a daily run after the day it covers, not the day it runs
    on. The ML DAG runs daily at 06:00 Sydney, so the run that starts on
    20 Dec at 06:00 gets logical_date 19 Dec 06:00 (data_interval_start,
    the start of the 24 hours it covers), and builds 19 Dec: the day whose
    trips have all finished by then.

    Example:
        Run starts:          20 Dec 06:00 Sydney
        data_interval_start: 19 Dec 06:00 Sydney (stored as 18 Dec 19:00 UTC)
        Returns:             date(2026, 12, 19)
    """

    context = get_current_context()

    return context["data_interval_start"].astimezone(SYDNEY).date()


def build_stop_arrival_labels() -> None:
    """
    Airflow task: build the ML stop_arrival_labels for one service day.

    Steps:

    1. Find the service day D of this run.
    2. Pick the Silver schedule run in use at the end of day D: the newest
       run at or before D+1 00:00 Sydney. A catch-up run weeks later still
       uses the timetable that day ran on.
    3. Read stop_times and stops from that run, and the day's Silver
       vehicle_positions, only the columns the labels need.
    4. Build the labels with transform_stop_arrival_labels.
    5. Overwrite
       s3://gold/stop_arrival_labels/service_date=YYYY-MM-DD/stop_arrival_labels.parquet
       and check it exists.

    On failure the error is logged and raised. Nothing is deleted, so a file
    from an earlier build stays in place.
    """

    service_date = None

    try:
        # --------------------------------------------------
        # 1. SERVICE DAY OF THIS RUN
        # --------------------------------------------------

        service_date = get_service_date()

        logger.info(
            "Building %s for service_date %s",
            STOP_ARRIVAL_LABELS_TABLE,
            service_date,
        )

        # --------------------------------------------------
        # 2. PICK SCHEDULE RUN
        # --------------------------------------------------

        # End of service day D in UTC. Example: service_date 2026-12-05
        # -> 2026-12-06 00:00 Sydney -> 2026-12-05 13:00 UTC.
        day_end = datetime.combine(
            service_date + timedelta(days=1),
            time(0),
            tzinfo=SYDNEY,
        ).astimezone(timezone.utc)

        schedule_run_id = select_schedule_run_id(
            minio_client,
            SILVER_BUCKET,
            SCHEDULE_PREFIX,
            day_end,
        )

        logger.info("Selected Silver schedule run_id: %s", schedule_run_id)

        # --------------------------------------------------
        # 3. READ SILVER INPUTS
        # --------------------------------------------------

        schedule_dfs = {}

        for schedule_table, columns in {
            "stop_times": ["trip_id", "stop_sequence", "stop_id", "arrival_time"],
            "stops": ["stop_id", "stop_lat", "stop_lon"],
        }.items():

            # Example:
            # gtfs/schedule/run_id=20261204_180010/stop_times.parquet
            object_name = (
                f"{SCHEDULE_PREFIX}run_id={schedule_run_id}/{schedule_table}.parquet"
            )

            schedule_dfs[schedule_table] = read_parquet_from_minio(
                SILVER_BUCKET,
                object_name,
                columns=columns,
            )

            logger.info(
                "Loaded %d rows from s3://%s/%s",
                schedule_dfs[schedule_table].height,
                SILVER_BUCKET,
                object_name,
            )

        vehicle_positions_df = read_vehicle_positions_for_day(
            service_date,
            [
                "start_date",
                "schedule_relationship",
                "trip_id",
                "route_id",
                "vehicle_id",
                "timestamp",
                "latitude",
                "longitude",
                "bearing",
            ],
        )

        # --------------------------------------------------
        # 4. BUILD LABELS
        # --------------------------------------------------

        labels_df = transform_stop_arrival_labels(
            vehicle_positions_df,
            schedule_dfs["stop_times"],
            schedule_dfs["stops"],
            service_date,
        )

        # --------------------------------------------------
        # 5. WRITE AND VERIFY
        # --------------------------------------------------

        # Example:
        # stop_arrival_labels/service_date=2026-12-05/stop_arrival_labels.parquet
        object_name = (
            f"{STOP_ARRIVAL_LABELS_TABLE}/service_date={service_date:%Y-%m-%d}/"
            f"{STOP_ARRIVAL_LABELS_TABLE}.parquet"
        )

        write_parquet_to_minio(labels_df, GOLD_BUCKET, object_name)

        minio_client.stat_object(GOLD_BUCKET, object_name)

        logger.info("Verified s3://%s/%s", GOLD_BUCKET, object_name)

        logger.info(
            "%s completed successfully for service_date %s.",
            STOP_ARRIVAL_LABELS_TABLE,
            service_date,
        )

        return None

    except Exception:

        logger.exception(
            "%s failed for service_date %s.",
            STOP_ARRIVAL_LABELS_TABLE,
            service_date,
        )

        raise


def build_ml_training_set() -> None:
    """
    Airflow task: build the ML training set for one service day.

    Runs after build_stop_arrival_labels for the same day, and uses its
    labels both as the answers to predict and as the bus's last stop and
    current delay at each reading.

    Steps:

    1. Find the service day D of this run.
    2. Pick the Silver schedule run in use at the end of day D, the same
       run the labels used: the newest run at or before D+1 00:00 Sydney.
    3. Read stop_times and stops from that run, the day's Silver
       vehicle_positions (only the columns needed), and the day's labels
       from Gold.
    4. Build the rows with transform_ml_training_set.
    5. Overwrite
       s3://gold/ml_training_set/service_date=YYYY-MM-DD/ml_training_set.parquet
       and check it exists.

    On failure the error is logged and raised. Nothing is deleted, so a file
    from an earlier build stays in place.
    """

    service_date = None

    try:
        # --------------------------------------------------
        # 1. SERVICE DAY OF THIS RUN
        # --------------------------------------------------

        service_date = get_service_date()

        logger.info(
            "Building %s for service_date %s",
            ML_TRAINING_SET_TABLE,
            service_date,
        )

        # --------------------------------------------------
        # 2. PICK SCHEDULE RUN
        # --------------------------------------------------

        # End of service day D in UTC. Example: service_date 2026-12-05
        # -> 2026-12-06 00:00 Sydney -> 2026-12-05 13:00 UTC.
        day_end = datetime.combine(
            service_date + timedelta(days=1),
            time(0),
            tzinfo=SYDNEY,
        ).astimezone(timezone.utc)

        schedule_run_id = select_schedule_run_id(
            minio_client,
            SILVER_BUCKET,
            SCHEDULE_PREFIX,
            day_end,
        )

        logger.info("Selected Silver schedule run_id: %s", schedule_run_id)

        # --------------------------------------------------
        # 3. READ SILVER AND GOLD INPUTS
        # --------------------------------------------------

        schedule_dfs = {}

        for schedule_table, columns in {
            "stop_times": ["trip_id", "stop_sequence", "stop_id", "arrival_time"],
            "stops": ["stop_id", "stop_lat", "stop_lon"],
        }.items():

            # Example:
            # gtfs/schedule/run_id=20261204_180010/stop_times.parquet
            object_name = (
                f"{SCHEDULE_PREFIX}run_id={schedule_run_id}/{schedule_table}.parquet"
            )

            schedule_dfs[schedule_table] = read_parquet_from_minio(
                SILVER_BUCKET,
                object_name,
                columns=columns,
            )

            logger.info(
                "Loaded %d rows from s3://%s/%s",
                schedule_dfs[schedule_table].height,
                SILVER_BUCKET,
                object_name,
            )

        vehicle_positions_df = read_vehicle_positions_for_day(
            service_date,
            [
                "start_date",
                "schedule_relationship",
                "trip_id",
                "route_id",
                "vehicle_id",
                "timestamp",
                "latitude",
                "longitude",
                "occupancy_status",
            ],
        )

        # Example:
        # stop_arrival_labels/service_date=2026-12-05/stop_arrival_labels.parquet
        labels_object_name = (
            f"{STOP_ARRIVAL_LABELS_TABLE}/service_date={service_date:%Y-%m-%d}/"
            f"{STOP_ARRIVAL_LABELS_TABLE}.parquet"
        )

        labels_df = read_parquet_from_minio(
            GOLD_BUCKET,
            labels_object_name,
            columns=[
                "trip_id",
                "stop_sequence",
                "stop_id",
                "scheduled_arrival_ts",
                "actual_arrival_ts",
                "delay_seconds",
            ],
        )

        logger.info(
            "Loaded %d labels from s3://%s/%s",
            labels_df.height,
            GOLD_BUCKET,
            labels_object_name,
        )

        # --------------------------------------------------
        # 4. BUILD TRAINING ROWS
        # --------------------------------------------------

        training_df = transform_ml_training_set(
            vehicle_positions_df,
            schedule_dfs["stop_times"],
            schedule_dfs["stops"],
            labels_df,
            service_date,
        )

        # --------------------------------------------------
        # 5. WRITE AND VERIFY
        # --------------------------------------------------

        # Example:
        # ml_training_set/service_date=2026-12-05/ml_training_set.parquet
        object_name = (
            f"{ML_TRAINING_SET_TABLE}/service_date={service_date:%Y-%m-%d}/"
            f"{ML_TRAINING_SET_TABLE}.parquet"
        )

        write_parquet_to_minio(training_df, GOLD_BUCKET, object_name)

        minio_client.stat_object(GOLD_BUCKET, object_name)

        logger.info("Verified s3://%s/%s", GOLD_BUCKET, object_name)

        logger.info(
            "%s completed successfully for service_date %s.",
            ML_TRAINING_SET_TABLE,
            service_date,
        )

        return None

    except Exception:

        logger.exception(
            "%s failed for service_date %s.",
            ML_TRAINING_SET_TABLE,
            service_date,
        )

        raise
