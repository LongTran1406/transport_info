"""Shared helper for choosing which Silver schedule run to use."""

from datetime import datetime, timezone

from minio import Minio


def select_schedule_run_id(
    minio_client: Minio,
    bucket: str,
    prefix: str,
    trigger_time: datetime,
) -> str:
    """Return the latest Silver schedule run_id at or before trigger_time.

    trigger_time must be timezone-aware. Raises FileNotFoundError if no
    schedule run exists at or before trigger_time.
    """

    objects = minio_client.list_objects(
        bucket,
        prefix=prefix,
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

    return schedule_run_id
