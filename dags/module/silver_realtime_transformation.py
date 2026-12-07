"""Silver GTFS realtime transformation."""

import os
import io
import gzip
import logging

import polars as pl
from minio import Minio
from google.transit import gtfs_realtime_pb2

from module.src.silver_realtime.vehicle_positions import transform_vehicle_positions
from module.src.silver_realtime.trip_updates import transform_trip_updates
from module.src.utils.transformations import flatten_trip_updates, flatten_vehicle_positions

from datetime import datetime, timezone
from airflow.operators.python import get_current_context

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

BUCKET = "bronze"
SILVER_BUCKET = "silver"
QUARANTINE_BUCKET = "quarantine"
PREFIX = "gtfs/realtime/"
SCHEDULE_PREFIX = "gtfs/schedule/"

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


def transform_silver_realtime() -> None:
    """Read and transform one hour of Bronze GTFS realtime feeds."""

    # --------------------------------------------------
    # GET AIRFLOW DATA INTERVAL AND TRIGGER TIME
    # --------------------------------------------------

    context = get_current_context()

    # The hour this run covers. Airflow gives timezone-aware datetimes.
    # Example for the 13:00 Sydney run: 12:00 -> 13:00 Sydney,
    # which is 01:00 -> 02:00 UTC (AEDT, UTC+11).
    interval_start = context["data_interval_start"]
    interval_end = context["data_interval_end"]

    # End of the hour being processed, in UTC. Used to select the Silver
    # schedule, so a catch-up run or rerun of an old hour uses the schedule
    # that existed at that hour, not the newest one.
    trigger_time = interval_end.astimezone(timezone.utc)

    # Set output_partition to None until Bronze files are selected.
    output_partition = None

    try:
        # --------------------------------------------------
        # 1. FIND SILVER SCHEDULE RUN AT OR BEFORE TRIGGER TIME
        # --------------------------------------------------

        objects = minio_client.list_objects(
            SILVER_BUCKET,
            prefix=SCHEDULE_PREFIX,
            recursive=True
        )

        matching_schedule_runs = []

        for obj in objects:

            # Use trips.parquet to identify each Silver schedule run.
            if not obj.object_name.endswith("/trips.parquet"):
                continue

            if "run_id=" not in obj.object_name:
                continue

            # Example:
            # gtfs/schedule/run_id=20261204_100000/trips.parquet
            # Result: 20261204_100000
            object_run_id = obj.object_name.split("run_id=", 1)[1].split("/", 1)[0]

            # run_id is the UTC time the Bronze schedule ZIP was fetched,
            # formatted YYYYMMDD_HHMMSS (see bronze_schedule_ingestion.py).
            object_time = datetime.strptime(
                object_run_id,
                "%Y%m%d_%H%M%S"
            ).replace(tzinfo=timezone.utc)

            # Keep only schedule runs at or before the trigger time.
            if object_time <= trigger_time:
                matching_schedule_runs.append((object_time, object_run_id))

        if not matching_schedule_runs:
            raise FileNotFoundError(
                "No Silver schedule run found at or before the trigger time."
            )

        # Select the latest Silver schedule run.
        _, schedule_run_id = max(
            matching_schedule_runs,
            key=lambda item: item[0]
        )

        logger.info("Selected Silver schedule run_id: %s", schedule_run_id)

        # --------------------------------------------------
        # 2. READ SILVER SCHEDULE REFERENCE TABLES
        # --------------------------------------------------

        reference_dfs = {
            "trips": None,
            "routes": None,
            "stops": None,
        }

        for table_name in reference_dfs:

            # Example:
            # gtfs/schedule/run_id=20261204_100000/trips.parquet
            object_name = (
                f"gtfs/schedule/run_id={schedule_run_id}/{table_name}.parquet"
            )

            response = minio_client.get_object(
                SILVER_BUCKET,
                object_name
            )

            try:
                reference_dfs[table_name] = pl.read_parquet(
                    io.BytesIO(response.read())
                )

            finally:
                response.close()
                response.release_conn()

            logger.info(
                "Loaded %d rows from s3://%s/%s",
                len(reference_dfs[table_name]),
                SILVER_BUCKET,
                object_name,
            )

        # --------------------------------------------------
        # 3. CHECK THAT REFERENCE TABLES CONTAIN DATA
        # --------------------------------------------------

        empty_tables = []

        for table_name, table_df in reference_dfs.items():

            if len(table_df) == 0:
                empty_tables.append(table_name)

        if len(empty_tables) > 0:
            raise ValueError(
                f"Empty Silver schedule tables: {empty_tables}"
            )

        valid_trips_df = reference_dfs["trips"]
        valid_routes_df = reference_dfs["routes"]
        valid_stops_df = reference_dfs["stops"]

        # --------------------------------------------------
        # 4. FIND BRONZE FEEDS FOR CURRENT DATA INTERVAL
        # --------------------------------------------------

        # Bronze paths are partitioned by UTC date and hour, so convert the
        # interval start from Sydney time to UTC before building the path.
        # Sydney's offset is a whole number of hours, so one Sydney hour
        # always maps to exactly one UTC hour folder.
        partition_time = interval_start.astimezone(timezone.utc)

        # Example: date=2026-11-23/hour=02
        # Also used as the output partition for Silver and Quarantine.
        hour_partition = (
            f"date={partition_time:%Y-%m-%d}/hour={partition_time:%H}"
        )

        feed_objects = {
            "vehicle_positions": [],
            "trip_updates": [],
        }

        for source in feed_objects:

            # List only this hour's folder, not the whole feed history.
            # Example prefix:
            # gtfs/realtime/vehicle_positions/date=2026-11-23/hour=02/
            objects = minio_client.list_objects(
                BUCKET,
                prefix=f"{PREFIX}{source}/{hour_partition}/",
                recursive=True
            )

            for obj in objects:

                if not obj.object_name.endswith(".pb.gz"):
                    continue

                # Example:
                # gtfs/realtime/vehicle_positions/date=2026-11-23/hour=02/data_022356.pb.gz
                # Result: 2026-11-23 02:23:56 UTC
                # object_date comes from "date=2026-11-23",
                # object_clock comes from "data_022356" (HHMMSS, UTC).
                object_date = obj.object_name.split("date=", 1)[1].split("/", 1)[0]
                object_clock = obj.object_name.rsplit("data_", 1)[1].removesuffix(".pb.gz")

                # The poller writes these names in UTC, so mark the time as UTC.
                object_time = datetime.strptime(
                    f"{object_date} {object_clock}",
                    "%Y-%m-%d %H%M%S"
                ).replace(tzinfo=timezone.utc)

                # Keep only objects belonging to this DAG run's data interval.
                # Start is inclusive, end is exclusive: a file at exactly
                # 03:00:00 belongs to the next hour's run.
                if interval_start <= object_time < interval_end:
                    feed_objects[source].append(obj)

        missing_sources = []

        for source, objects in feed_objects.items():

            if len(objects) == 0:
                missing_sources.append(source)

        if len(missing_sources) > 0:
            raise FileNotFoundError(
                f"No Bronze realtime files for this data interval: {missing_sources}"
            )

        output_partition = hour_partition

        logger.info("Selected Bronze partition: %s", output_partition)

        # --------------------------------------------------
        # 5. DECODE BRONZE FEEDS INTO POLARS
        # --------------------------------------------------

        flattened_dfs = {
            "vehicle_positions": [],
            "trip_updates": [],
        }

        for source, objects in feed_objects.items():

            for obj in objects:

                response = minio_client.get_object(
                    BUCKET,
                    obj.object_name
                )

                try:
                    data = gzip.decompress(response.read())

                finally:
                    response.close()
                    response.release_conn()

                feed = gtfs_realtime_pb2.FeedMessage()
                feed.ParseFromString(data)

                if source == "vehicle_positions":
                    feed_df = flatten_vehicle_positions(feed)
                else:
                    feed_df = flatten_trip_updates(feed)

                # Skip snapshots that contain no entities.
                if feed_df.height == 0:
                    logger.info("No records in %s", obj.object_name)
                    continue

                flattened_dfs[source].append(feed_df)

        empty_sources = []

        for source, dfs in flattened_dfs.items():

            if len(dfs) == 0:
                empty_sources.append(source)

        if len(empty_sources) > 0:
            raise ValueError(
                f"No realtime records decoded for: {empty_sources}"
            )

        # Relaxed concat: a column that is all-null in one snapshot
        # still combines with the same column typed in another.
        vehicle_positions_df = pl.concat(
            flattened_dfs["vehicle_positions"],
            how="vertical_relaxed",
        )

        # --------------------------------------------------
        # 6. TRANSFORM VEHICLE_POSITIONS
        # --------------------------------------------------

        valid_vehicle_positions_df, quarantined_vehicle_positions_df = (
            transform_vehicle_positions(
                vehicle_positions_df,
                valid_trips_df,
                valid_routes_df,
                valid_stops_df,
            )
        )

        # Example:
        # silver/gtfs/realtime/vehicle_positions/date=2026-11-23/hour=02/vehicle_positions.parquet
        valid_vehicle_positions_object = (
            f"gtfs/realtime/vehicle_positions/{output_partition}/vehicle_positions.parquet"
        )

        # Example:
        # quarantine/gtfs/realtime/vehicle_positions/date=2026-11-23/hour=02/quarantine/vehicle_positions.parquet
        quarantine_vehicle_positions_object = (
            f"gtfs/realtime/vehicle_positions/{output_partition}/quarantine/vehicle_positions.parquet"
        )

        write_parquet_to_minio(
            valid_vehicle_positions_df,
            SILVER_BUCKET,
            valid_vehicle_positions_object,
        )

        write_parquet_to_minio(
            quarantined_vehicle_positions_df,
            QUARANTINE_BUCKET,
            quarantine_vehicle_positions_object,
        )

        # --------------------------------------------------
        # 7. TRANSFORM TRIP_UPDATES
        # --------------------------------------------------

        # A full hour of trip_updates is millions of rows and runs out of
        # memory when transformed at once. Every trip_updates check looks at
        # one row on its own, so transforming one snapshot at a time gives
        # the same result with a much lower memory peak.
        valid_trip_updates_parts = []
        quarantined_trip_updates_parts = []

        while flattened_dfs["trip_updates"]:

            # pop(0) keeps time order and releases each raw snapshot
            # once it has been transformed.
            snapshot_df = flattened_dfs["trip_updates"].pop(0)

            valid_part_df, quarantined_part_df = transform_trip_updates(
                snapshot_df,
                valid_trips_df,
                valid_routes_df,
                valid_stops_df,
            )

            valid_trip_updates_parts.append(valid_part_df)
            quarantined_trip_updates_parts.append(quarantined_part_df)

        valid_trip_updates_df = pl.concat(
            valid_trip_updates_parts,
            how="vertical_relaxed",
        )

        quarantined_trip_updates_df = pl.concat(
            quarantined_trip_updates_parts,
            how="vertical_relaxed",
        )

        # Example:
        # silver/gtfs/realtime/trip_updates/date=2026-11-23/hour=02/trip_updates.parquet
        valid_trip_updates_object = (
            f"gtfs/realtime/trip_updates/{output_partition}/trip_updates.parquet"
        )

        # Example:
        # quarantine/gtfs/realtime/trip_updates/date=2026-11-23/hour=02/quarantine/trip_updates.parquet
        quarantine_trip_updates_object = (
            f"gtfs/realtime/trip_updates/{output_partition}/quarantine/trip_updates.parquet"
        )

        write_parquet_to_minio(
            valid_trip_updates_df,
            SILVER_BUCKET,
            valid_trip_updates_object,
        )

        write_parquet_to_minio(
            quarantined_trip_updates_df,
            QUARANTINE_BUCKET,
            quarantine_trip_updates_object,
        )

        # --------------------------------------------------
        # 8. VERIFY ALL 4 OUTPUT FILES
        # --------------------------------------------------

        expected_objects = [
            (SILVER_BUCKET, valid_vehicle_positions_object),
            (QUARANTINE_BUCKET, quarantine_vehicle_positions_object),
            (SILVER_BUCKET, valid_trip_updates_object),
            (QUARANTINE_BUCKET, quarantine_trip_updates_object),
        ]

        # Check that every expected object exists in MinIO.
        for bucket, object_name in expected_objects:

            minio_client.stat_object(
                bucket,
                object_name,
            )

            logger.info(
                "Verified s3://%s/%s",
                bucket,
                object_name,
            )

        logger.info(
            "All 4 output files verified for %s.",
            output_partition,
        )

        logger.info(
            "Silver GTFS realtime transformation completed successfully."
        )

        return None

    except Exception:

        logger.exception(
            "Silver GTFS realtime processing failed for %s.",
            output_partition,
        )

        # --------------------------------------------------
        # 9. CLEAN UP INCOMPLETE OUTPUTS
        # --------------------------------------------------

        if output_partition is not None:

            logger.info(
                "Cleaning up Silver and Quarantine objects for %s.",
                output_partition,
            )

            try:
                # Delete only objects belonging to the current partition.
                for source in ["vehicle_positions", "trip_updates"]:

                    # Example:
                    # gtfs/realtime/vehicle_positions/date=2026-11-23/hour=02/
                    run_prefix = f"gtfs/realtime/{source}/{output_partition}/"

                    for bucket in [SILVER_BUCKET, QUARANTINE_BUCKET]:

                        existing_objects = minio_client.list_objects(
                            bucket,
                            prefix=run_prefix,
                            recursive=True,
                        )

                        for existing_object in existing_objects:

                            minio_client.remove_object(
                                bucket,
                                existing_object.object_name,
                            )

                            logger.info(
                                "Deleted s3://%s/%s",
                                bucket,
                                existing_object.object_name,
                            )

                logger.info(
                    "Cleanup completed for %s.",
                    output_partition,
                )

            except Exception:
                logger.exception(
                    "Failed to completely clean up %s.",
                    output_partition,
                )

        # Re-raise the original exception so Airflow marks the task as failed.
        raise
