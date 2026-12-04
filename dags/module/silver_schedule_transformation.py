"""Silver static GTFS schedule transformation."""

import os
import io
import zipfile
import logging

import polars as pl
from minio import Minio

from module.src.silver_schedule.agency import transform_agency
from module.src.silver_schedule.routes import transform_routes
from module.src.silver_schedule.trips import transform_trips
from module.src.silver_schedule.stop_times import transform_stop_times
from module.src.silver_schedule.stops import transform_stops
from module.src.silver_schedule.shapes import transform_shapes
from module.src.silver_schedule.calendar import transform_calendar
from module.src.silver_schedule.calendar_dates import transform_calendar_dates
from module.src.silver_schedule.notes import transform_notes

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
PREFIX = "gtfs/schedule/"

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


def transform_silver_schedule() -> None:
    """Read and transform all Bronze GTFS schedule tables."""

    # --------------------------------------------------
    # GET AIRFLOW DATA INTERVAL
    # --------------------------------------------------

    context = get_current_context()
    interval_start = context["data_interval_start"]
    interval_end = context["data_interval_end"]

    # Set run_id to None until a Bronze object is selected.
    run_id = None

    try:
        # --------------------------------------------------
        # 1. FIND BRONZE ZIP FOR CURRENT DATA INTERVAL
        # --------------------------------------------------

        objects = minio_client.list_objects(
            BUCKET,
            prefix=PREFIX,
            recursive=True
        )

        matching_objects = []

        for obj in objects:

            if not obj.object_name.endswith(".zip"):
                continue

            # Check that the Bronze object contains a run_id.
            if "run_id=" not in obj.object_name:
                continue

            # Extract run_id from the Bronze object path.
            # Example:
            # gtfs/schedule/run_id=20261204_100000/schedule.zip
            # Result: 20261204_100000
            object_run_id = obj.object_name.split("run_id=", 1)[1].split("/", 1)[0]

            # Convert run_id into a UTC datetime.
            object_time = datetime.strptime(
                object_run_id,
                "%Y%m%d_%H%M%S"
            ).replace(tzinfo=timezone.utc)

            # Keep only objects belonging to this DAG run's data interval.
            if interval_start <= object_time < interval_end:
                matching_objects.append((object_time, object_run_id, obj))

        if not matching_objects:
            raise FileNotFoundError(
                "No Bronze ZIP found for this data interval."
            )

        # Select the latest Bronze ZIP within the data interval.
        _, run_id, selected_object = max(
            matching_objects,
            key=lambda item: item[0]
        )

        logger.info(
            "Selected Bronze object: %s",
            selected_object.object_name
        )

        logger.info("Selected Bronze run_id: %s", run_id)

        # --------------------------------------------------
        # 2. READ ALL STATIC GTFS TABLES FROM BRONZE ZIP
        # --------------------------------------------------

        table_dfs = {
            "agency": None,
            "routes": None,
            "trips": None,
            "stop_times": None,
            "stops": None,
            "shapes": None,
            "calendar": None,
            "calendar_dates": None,
            "notes": None,
        }

        response = minio_client.get_object(
            BUCKET,
            selected_object.object_name
        )

        try:
            with zipfile.ZipFile(io.BytesIO(response.read())) as archive:

                for filename in archive.namelist():

                    # Get the filename without its directory.
                    file_basename = os.path.basename(filename)

                    # Skip files that are not CSV text files.
                    if not file_basename.endswith(".txt"):
                        continue

                    # Remove the .txt extension to get the table name.
                    # Example: agency.txt -> agency
                    table_name = file_basename.removesuffix(".txt")

                    # Skip tables that are not part of our processing scope.
                    if table_name not in table_dfs:
                        continue

                    # Read the GTFS table into a Polars DataFrame.
                    # Keep all source columns as strings initially.
                    with archive.open(filename) as file:
                        table_dfs[table_name] = pl.read_csv(
                            file,
                            infer_schema=False,
                        )

                    logger.info(
                        "First row from %s:\n%s",
                        filename,
                        table_dfs[table_name].head(1)
                    )

        finally:
            response.close()
            response.release_conn()

        # --------------------------------------------------
        # 3. CHECK THAT ALL REQUIRED SCHEDULE TABLES EXIST
        # --------------------------------------------------

        missing_tables = []

        for table_name, table_df in table_dfs.items():

            if table_df is None:
                missing_tables.append(table_name)

        if len(missing_tables) > 0:
            raise FileNotFoundError(
                f"Missing required GTFS schedule tables: {missing_tables}"
            )

        # Assign the raw DataFrames to table-specific variables.
        agency_df = table_dfs["agency"]
        routes_df = table_dfs["routes"]
        trips_df = table_dfs["trips"]
        stop_times_df = table_dfs["stop_times"]
        stops_df = table_dfs["stops"]
        shapes_df = table_dfs["shapes"]
        calendar_df = table_dfs["calendar"]
        calendar_dates_df = table_dfs["calendar_dates"]
        notes_df = table_dfs["notes"]

        # --------------------------------------------------
        # 4. TRANSFORM AGENCY
        # --------------------------------------------------

        valid_agency_df, quarantined_agency_df = transform_agency(
            agency_df
        )

        valid_agency_object = (
            f"gtfs/schedule/run_id={run_id}/agency.parquet"
        )

        quarantine_agency_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/agency.parquet"
        )

        write_parquet_to_minio(
            valid_agency_df,
            SILVER_BUCKET,
            valid_agency_object,
        )

        write_parquet_to_minio(
            quarantined_agency_df,
            QUARANTINE_BUCKET,
            quarantine_agency_object,
        )

        # --------------------------------------------------
        # 5. TRANSFORM ROUTES
        # --------------------------------------------------

        valid_routes_df, quarantined_routes_df = transform_routes(
            routes_df,
            valid_agency_df,
        )

        valid_routes_object = (
            f"gtfs/schedule/run_id={run_id}/routes.parquet"
        )

        quarantine_routes_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/routes.parquet"
        )

        write_parquet_to_minio(
            valid_routes_df,
            SILVER_BUCKET,
            valid_routes_object,
        )

        write_parquet_to_minio(
            quarantined_routes_df,
            QUARANTINE_BUCKET,
            quarantine_routes_object,
        )

        # --------------------------------------------------
        # 6. TRANSFORM CALENDAR
        # --------------------------------------------------

        valid_calendar_df, quarantined_calendar_df = transform_calendar(
            calendar_df
        )

        valid_calendar_object = (
            f"gtfs/schedule/run_id={run_id}/calendar.parquet"
        )

        quarantine_calendar_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/calendar.parquet"
        )

        write_parquet_to_minio(
            valid_calendar_df,
            SILVER_BUCKET,
            valid_calendar_object,
        )

        write_parquet_to_minio(
            quarantined_calendar_df,
            QUARANTINE_BUCKET,
            quarantine_calendar_object,
        )

        # --------------------------------------------------
        # 7. TRANSFORM CALENDAR_DATES
        # --------------------------------------------------

        valid_calendar_dates_df, quarantined_calendar_dates_df = (
            transform_calendar_dates(calendar_dates_df)
        )

        valid_calendar_dates_object = (
            f"gtfs/schedule/run_id={run_id}/calendar_dates.parquet"
        )

        quarantine_calendar_dates_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/calendar_dates.parquet"
        )

        write_parquet_to_minio(
            valid_calendar_dates_df,
            SILVER_BUCKET,
            valid_calendar_dates_object,
        )

        write_parquet_to_minio(
            quarantined_calendar_dates_df,
            QUARANTINE_BUCKET,
            quarantine_calendar_dates_object,
        )

        # --------------------------------------------------
        # 8. TRANSFORM SHAPES
        # --------------------------------------------------

        valid_shapes_df, quarantined_shapes_df = transform_shapes(
            shapes_df
        )

        valid_shapes_object = (
            f"gtfs/schedule/run_id={run_id}/shapes.parquet"
        )

        quarantine_shapes_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/shapes.parquet"
        )

        write_parquet_to_minio(
            valid_shapes_df,
            SILVER_BUCKET,
            valid_shapes_object,
        )

        write_parquet_to_minio(
            quarantined_shapes_df,
            QUARANTINE_BUCKET,
            quarantine_shapes_object,
        )

        # --------------------------------------------------
        # 9. TRANSFORM NOTES
        # --------------------------------------------------

        valid_notes_df, quarantined_notes_df = transform_notes(
            notes_df
        )

        valid_notes_object = (
            f"gtfs/schedule/run_id={run_id}/notes.parquet"
        )

        quarantine_notes_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/notes.parquet"
        )

        write_parquet_to_minio(
            valid_notes_df,
            SILVER_BUCKET,
            valid_notes_object,
        )

        write_parquet_to_minio(
            quarantined_notes_df,
            QUARANTINE_BUCKET,
            quarantine_notes_object,
        )

        # --------------------------------------------------
        # 10. TRANSFORM TRIPS
        # --------------------------------------------------

        valid_trips_df, quarantined_trips_df = transform_trips(
            trips_df,
            valid_routes_df,
            valid_calendar_df,
            valid_calendar_dates_df,
            valid_shapes_df,
            valid_notes_df,
        )

        valid_trips_object = (
            f"gtfs/schedule/run_id={run_id}/trips.parquet"
        )

        quarantine_trips_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/trips.parquet"
        )

        write_parquet_to_minio(
            valid_trips_df,
            SILVER_BUCKET,
            valid_trips_object,
        )

        write_parquet_to_minio(
            quarantined_trips_df,
            QUARANTINE_BUCKET,
            quarantine_trips_object,
        )

        # --------------------------------------------------
        # 11. TRANSFORM STOPS
        # --------------------------------------------------

        valid_stops_df, quarantined_stops_df = transform_stops(
            stops_df
        )

        valid_stops_object = (
            f"gtfs/schedule/run_id={run_id}/stops.parquet"
        )

        quarantine_stops_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/stops.parquet"
        )

        write_parquet_to_minio(
            valid_stops_df,
            SILVER_BUCKET,
            valid_stops_object,
        )

        write_parquet_to_minio(
            quarantined_stops_df,
            QUARANTINE_BUCKET,
            quarantine_stops_object,
        )

        # --------------------------------------------------
        # 12. TRANSFORM STOP_TIMES
        # --------------------------------------------------

        valid_stop_times_df, quarantined_stop_times_df = (
            transform_stop_times(
                stop_times_df,
                valid_trips_df,
                valid_stops_df,
                valid_notes_df,
            )
        )

        valid_stop_times_object = (
            f"gtfs/schedule/run_id={run_id}/stop_times.parquet"
        )

        quarantine_stop_times_object = (
            f"gtfs/schedule/run_id={run_id}/quarantine/stop_times.parquet"
        )

        write_parquet_to_minio(
            valid_stop_times_df,
            SILVER_BUCKET,
            valid_stop_times_object,
        )

        write_parquet_to_minio(
            quarantined_stop_times_df,
            QUARANTINE_BUCKET,
            quarantine_stop_times_object,
        )

        # --------------------------------------------------
        # 13. VERIFY ALL 18 OUTPUT FILES
        # --------------------------------------------------

        table_names = [
            "agency",
            "routes",
            "trips",
            "stop_times",
            "stops",
            "shapes",
            "calendar",
            "calendar_dates",
            "notes",
        ]

        expected_objects = []

        for table_name in table_names:

            # Expected valid Silver object.
            valid_object_name = (
                f"gtfs/schedule/run_id={run_id}/{table_name}.parquet"
            )

            expected_objects.append(
                (SILVER_BUCKET, valid_object_name)
            )

            # Expected quarantine object.
            quarantine_object_name = (
                f"gtfs/schedule/run_id={run_id}/quarantine/{table_name}.parquet"
            )

            expected_objects.append(
                (QUARANTINE_BUCKET, quarantine_object_name)
            )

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
            "All 18 output files verified for run_id=%s.",
            run_id,
        )

        logger.info(
            "Silver GTFS schedule transformation completed successfully."
        )

        return None

    except Exception:

        logger.exception(
            "Silver GTFS schedule processing failed for run_id=%s.",
            run_id,
        )

        # --------------------------------------------------
        # 14. CLEAN UP INCOMPLETE OUTPUTS
        # --------------------------------------------------

        if run_id is not None:

            logger.info(
                "Cleaning up Silver and Quarantine objects for run_id=%s.",
                run_id,
            )

            try:
                # Delete only objects belonging to the current run_id.
                run_prefix = f"gtfs/schedule/run_id={run_id}/"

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
                    "Cleanup completed for run_id=%s.",
                    run_id,
                )

            except Exception:
                logger.exception(
                    "Failed to completely clean up run_id=%s.",
                    run_id,
                )

        # Re-raise the original exception so Airflow marks the task as failed.
        raise