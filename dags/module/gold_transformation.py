"""Gold transformation: daily per-route tables and star schema for BI."""

import os
import io
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Callable

import polars as pl
from minio import Minio
from minio.error import S3Error
from airflow.operators.python import get_current_context

from module.src.gold.dim_route import transform_dim_route
from module.src.gold.dim_stop import transform_dim_stop
from module.src.gold.dim_date import transform_dim_date
from module.src.gold.fact_trip import transform_fact_trip
from module.src.gold.fact_stop_arrival import transform_fact_stop_arrival
from module.src.gold.route_daily_trips import transform_route_daily_trips
from module.src.gold.route_daily_occupancy import transform_route_daily_occupancy
from module.src.gold.route_daily_delay import transform_route_daily_delay
from module.src.utils.schedule_run import select_schedule_run_id

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# MinIO client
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

# Days covered by dim_date. Extend the last day before 2031.
DIM_DATE_FIRST_DAY = date(2026, 1, 1)
DIM_DATE_LAST_DAY = date(2030, 12, 31)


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


def select_service_dates(interval_start: datetime) -> list[date]:
    """
    Return the service days touched by this run's hour of Silver data.

    These are the start_date values in this hour's Silver vehicle_positions
    file: usually one day, two around midnight while the previous day's
    trips are still running.

    Example:
        Input:
            interval_start = 2026-12-06 00:00 Sydney (2026-12-05 13:00 UTC)

        File read (UTC hour folder that Silver wrote for this run):
            gtfs/realtime/vehicle_positions/date=2026-12-05/hour=13/vehicle_positions.parquet

        start_date values in that file:
            2026-12-05  (trips that started before midnight, still running)
            2026-12-06  (trips that started after midnight)

        Output:
            [date(2026, 12, 5), date(2026, 12, 6)]

        For a normal daytime hour, e.g. 2026-12-18 22:00 Sydney, the output
        is one day: [date(2026, 12, 18)]. For an hour with no readings the
        output is [], and the caller skips the run.
    """

    # Same UTC hour folder that Silver wrote for this run.
    # Example: date=2026-12-04/hour=06
    partition_time = interval_start.astimezone(timezone.utc)

    object_name = (
        f"{VEHICLE_POSITIONS_PREFIX}"
        f"date={partition_time:%Y-%m-%d}/hour={partition_time:%H}/"
        "vehicle_positions.parquet"
    )

    hour_df = read_parquet_from_minio(
        SILVER_BUCKET,
        object_name,
        columns=["start_date"],
    )

    service_dates = sorted(
        hour_df["start_date"].drop_nulls().unique().to_list()
    )

    logger.info(
        "Service dates in s3://%s/%s: %s",
        SILVER_BUCKET,
        object_name,
        [f"{d:%Y-%m-%d}" for d in service_dates],
    )

    return service_dates


def build_gold_table(
    table_name: str,
    vehicle_positions_columns: list[str],
    schedule_columns: dict[str, list[str]],
    transform: Callable[..., pl.DataFrame],
) -> None:
    """
    Rebuild one Gold table for the service days touched by this run.

    For each service day: read the day's Silver vehicle_positions and the
    schedule tables, call transform, add updated_at, and overwrite
    s3://gold/<table_name>/service_date=YYYY-MM-DD/<table_name>.parquet.

    transform is called as transform(vehicle_positions_df, *schedule_dfs,
    service_date), with schedule_dfs in the order of schedule_columns.

    On failure the error is logged and raised. Nothing is deleted, so the
    file from the previous run stays in place.
    """

    # --------------------------------------------------
    # GET AIRFLOW DATA INTERVAL AND TRIGGER TIME
    # --------------------------------------------------

    context = get_current_context()

    interval_start = context["data_interval_start"]
    interval_end = context["data_interval_end"]

    # Same rule as Silver: use the schedule that existed at the end of the
    # hour, so a catch-up run of an old hour uses that hour's schedule.
    trigger_time = interval_end.astimezone(timezone.utc)

    service_date = None

    try:
        # --------------------------------------------------
        # 1. FIND SERVICE DAYS TO REBUILD
        # --------------------------------------------------

        service_dates = select_service_dates(interval_start)

        if not service_dates:
            logger.info(
                "%s: no vehicle readings in this hour, nothing to rebuild.",
                table_name,
            )
            return None

        # --------------------------------------------------
        # 2. READ SILVER SCHEDULE TABLES
        # --------------------------------------------------

        schedule_run_id = select_schedule_run_id(
            minio_client,
            SILVER_BUCKET,
            SCHEDULE_PREFIX,
            trigger_time,
        )

        logger.info("Selected Silver schedule run_id: %s", schedule_run_id)

        schedule_dfs = []

        for schedule_table, columns in schedule_columns.items():

            # Example:
            # gtfs/schedule/run_id=20261204_100000/routes.parquet
            object_name = (
                f"{SCHEDULE_PREFIX}run_id={schedule_run_id}/{schedule_table}.parquet"
            )

            schedule_df = read_parquet_from_minio(
                SILVER_BUCKET,
                object_name,
                columns=columns,
            )

            logger.info(
                "Loaded %d rows from s3://%s/%s",
                schedule_df.height,
                SILVER_BUCKET,
                object_name,
            )

            schedule_dfs.append(schedule_df)

        # --------------------------------------------------
        # 3. BUILD, WRITE AND VERIFY EACH SERVICE DAY
        # --------------------------------------------------

        for service_date in service_dates:

            vehicle_positions_df = read_vehicle_positions_for_day(
                service_date,
                vehicle_positions_columns,
            )

            gold_df = transform(
                vehicle_positions_df,
                *schedule_dfs,
                service_date,
            )

            # When this file was built. The day's file is rebuilt every hour,
            # so this tells the dashboard how recent today's numbers are.
            gold_df = gold_df.with_columns(
                pl.lit(datetime.now(timezone.utc)).alias("updated_at")
            )

            # Example:
            # route_daily_trips/service_date=2026-12-04/route_daily_trips.parquet
            object_name = (
                f"{table_name}/service_date={service_date:%Y-%m-%d}/{table_name}.parquet"
            )

            write_parquet_to_minio(gold_df, GOLD_BUCKET, object_name)

            minio_client.stat_object(GOLD_BUCKET, object_name)

            logger.info("Verified s3://%s/%s", GOLD_BUCKET, object_name)

        logger.info(
            "%s completed successfully for %d service day(s).",
            table_name,
            len(service_dates),
        )

        return None

    except Exception:

        logger.exception(
            "%s failed for service_date %s.",
            table_name,
            service_date,
        )

        raise


def build_gold_route_daily_trips() -> None:
    """Airflow task: rebuild gold route_daily_trips."""

    build_gold_table(
        table_name="route_daily_trips",
        vehicle_positions_columns=["start_date", "route_id", "trip_id"],
        schedule_columns={
            "routes": ["route_id", "route_short_name", "route_long_name"],
        },
        transform=transform_route_daily_trips,
    )


def build_gold_route_daily_occupancy() -> None:
    """Airflow task: rebuild gold route_daily_occupancy."""

    build_gold_table(
        table_name="route_daily_occupancy",
        vehicle_positions_columns=[
            "start_date",
            "route_id",
            "vehicle_id",
            "timestamp",
            "occupancy_status",
        ],
        schedule_columns={
            "routes": ["route_id", "route_short_name", "route_long_name"],
        },
        transform=transform_route_daily_occupancy,
    )


def build_gold_route_daily_delay() -> None:
    """Airflow task: rebuild gold route_daily_delay."""

    build_gold_table(
        table_name="route_daily_delay",
        vehicle_positions_columns=[
            "start_date",
            "route_id",
            "trip_id",
            "vehicle_id",
            "timestamp",
            "latitude",
            "longitude",
            "bearing",
        ],
        # Order must match transform_route_daily_delay's arguments.
        schedule_columns={
            "stop_times": ["trip_id", "stop_sequence", "stop_id", "arrival_time"],
            "stops": ["stop_id", "stop_lat", "stop_lon"],
            "routes": ["route_id", "route_short_name", "route_long_name"],
        },
        transform=transform_route_daily_delay,
    )


def build_gold_fact_trip() -> None:
    """Airflow task: rebuild gold fact_trip."""

    build_gold_table(
        table_name="fact_trip",
        vehicle_positions_columns=[
            "start_date",
            "trip_id",
            "route_id",
            "direction_id",
            "start_time",
            "vehicle_id",
            "timestamp",
            "occupancy_status",
        ],
        schedule_columns={
            "trips": ["trip_id", "trip_headsign"],
        },
        transform=transform_fact_trip,
    )


def build_gold_fact_stop_arrival() -> None:
    """Airflow task: rebuild gold fact_stop_arrival."""

    build_gold_table(
        table_name="fact_stop_arrival",
        vehicle_positions_columns=[
            "start_date",
            "route_id",
            "trip_id",
            "vehicle_id",
            "timestamp",
            "latitude",
            "longitude",
            "bearing",
            "occupancy_status",
        ],
        # Order must match transform_fact_stop_arrival's arguments.
        schedule_columns={
            "stop_times": ["trip_id", "stop_sequence", "stop_id", "arrival_time"],
            "stops": ["stop_id", "stop_lat", "stop_lon"],
        },
        transform=transform_fact_stop_arrival,
    )


def read_existing_dimension(table_name: str) -> pl.DataFrame | None:
    """
    Read the Gold dimension written by the previous run.

    Returns None only if the file does not exist yet (first run). Any other
    error is raised: treating it as a first run would rebuild the dimension
    without the routes or stops that have left the timetable.
    """

    try:
        return read_parquet_from_minio(
            GOLD_BUCKET,
            f"{table_name}/{table_name}.parquet",
        )

    except S3Error as error:

        if error.code == "NoSuchKey":
            logger.info("%s: no existing file, first run.", table_name)
            return None

        raise


def build_gold_dimensions() -> None:
    """
    Airflow task: rebuild gold dim_route, dim_stop and dim_date.

    Runs once a day, after the Silver schedule task. Each dimension is one
    file that is overwritten every run, e.g.
    s3://gold/dim_route/dim_route.parquet.

    It always uses the newest Silver schedule, not the one of the day being
    run. Otherwise, re-running an old day would put old names back.

    On failure the error is logged and raised. Nothing is deleted, so the
    files from the previous run stay in place.
    """

    try:
        # --------------------------------------------------
        # 1. READ THE NEWEST SILVER SCHEDULE
        # --------------------------------------------------

        schedule_run_id = select_schedule_run_id(
            minio_client,
            SILVER_BUCKET,
            SCHEDULE_PREFIX,
            datetime.now(timezone.utc),
        )

        logger.info("Selected Silver schedule run_id: %s", schedule_run_id)

        # Example:
        # gtfs/schedule/run_id=20261204_100000/
        schedule_folder = f"{SCHEDULE_PREFIX}run_id={schedule_run_id}/"

        routes_df = read_parquet_from_minio(
            SILVER_BUCKET, f"{schedule_folder}routes.parquet"
        )
        agency_df = read_parquet_from_minio(
            SILVER_BUCKET, f"{schedule_folder}agency.parquet"
        )
        stops_df = read_parquet_from_minio(
            SILVER_BUCKET, f"{schedule_folder}stops.parquet"
        )

        # --------------------------------------------------
        # 2. BUILD ALL THREE BEFORE WRITING ANY
        # --------------------------------------------------

        dimensions = {
            "dim_route": transform_dim_route(
                routes_df,
                agency_df,
                read_existing_dimension("dim_route"),
            ),
            "dim_stop": transform_dim_stop(
                stops_df,
                read_existing_dimension("dim_stop"),
            ),
            "dim_date": transform_dim_date(
                DIM_DATE_FIRST_DAY,
                DIM_DATE_LAST_DAY,
            ),
        }

        # --------------------------------------------------
        # 3. WRITE AND VERIFY
        # --------------------------------------------------

        updated_at = datetime.now(timezone.utc)

        for table_name, dim_df in dimensions.items():

            # Example: dim_route/dim_route.parquet
            object_name = f"{table_name}/{table_name}.parquet"

            write_parquet_to_minio(
                dim_df.with_columns(pl.lit(updated_at).alias("updated_at")),
                GOLD_BUCKET,
                object_name,
            )

            minio_client.stat_object(GOLD_BUCKET, object_name)

            logger.info("Verified s3://%s/%s", GOLD_BUCKET, object_name)

    except Exception:

        logger.exception("Gold dimensions failed.")

        raise
