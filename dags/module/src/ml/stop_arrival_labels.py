"""ML transformation for the stop_arrival_labels table."""

import logging
from datetime import date

import polars as pl

from module.src.utils.stop_matching import match_stop_arrivals

logger = logging.getLogger(__name__)


def transform_stop_arrival_labels(
    vehicle_positions_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    stops_df: pl.DataFrame,
    service_date: date,
    max_distance_m: float = 50,
    trip_batch_size: int = 2000,
) -> pl.DataFrame:
    """
    Build the labels for the arrival-delay model: the actual delay at each
    stop a bus was seen to reach on one service day.

    How the labels are built:

    1. Keep only readings of scheduled trips (schedule_relationship 0).
       Added, cancelled and replacement trips do not follow a timetable the
       model can learn from.
    2. Match the readings to the trips' stops with match_stop_arrivals, the
       same rule Gold route_daily_delay uses: the closest reading within
       max_distance_m of a stop is the arrival, and delay is actual minus
       scheduled arrival. Stop 1 and stops passed between readings get no
       label.
    3. Add service_date, so each row is keyed by service_date + trip_id +
       stop_sequence. A trip_id runs again on other days, so it is not
       unique on its own.

    The training set uses these labels in two ways: as the target to
    predict at a stop ahead of the bus, and, for labels already reached at
    the time of a reading, as the bus's last stop and current delay.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day. Needs
            start_date, schedule_relationship, trip_id, route_id, vehicle_id,
            timestamp, latitude, longitude and bearing.
        stop_times_df (pl.DataFrame): Silver stop_times table from the
            selected schedule run. Needs trip_id, stop_sequence, stop_id and
            arrival_time.
        stops_df (pl.DataFrame): Silver stops table from the same run. Needs
            stop_id, stop_lat and stop_lon.
        service_date (date): Sydney service day to build, matched against
            start_date.
        max_distance_m (float): Largest distance in metres between a reading
            and a stop that still counts as arriving at the stop.
        trip_batch_size (int): Number of trips paired with their stops at a
            time, to limit memory.

    Returns:
        pl.DataFrame: One row per matched trip and stop with service_date,
            trip_id, stop_sequence, route_id, stop_id, scheduled_arrival_ts,
            actual_arrival_ts, distance_m and delay_seconds.

    Example:
        service_date=2026-12-05, trip_id=2803662, stop_sequence=5,
        route_id=2509_350, stop_id=202425,
        scheduled_arrival_ts=2026-12-05 12:57:00 UTC,
        actual_arrival_ts=2026-12-05 13:03:25 UTC, distance_m=32.1,
        delay_seconds=385
    """

    # --------------------------------------------------
    # 1. SCHEDULED TRIPS ONLY
    # --------------------------------------------------

    # Silver already sets a missing schedule_relationship to 0, so null
    # does not need handling here.
    scheduled_df = vehicle_positions_df.filter(
        pl.col("schedule_relationship") == 0
    )

    logger.info(
        "stop_arrival_labels: %d of %d readings belong to scheduled trips",
        scheduled_df.height,
        vehicle_positions_df.height,
    )

    # --------------------------------------------------
    # 2. ARRIVAL AND DELAY AT EACH STOP
    # --------------------------------------------------

    stop_arrivals_df = match_stop_arrivals(
        scheduled_df,
        stop_times_df,
        stops_df,
        service_date,
        max_distance_m=max_distance_m,
        trip_batch_size=trip_batch_size,
    )

    # --------------------------------------------------
    # 3. KEY BY SERVICE DAY
    # --------------------------------------------------

    labels_df = stop_arrivals_df.select(
        pl.lit(service_date).alias("service_date"),
        "trip_id",
        "stop_sequence",
        "route_id",
        "stop_id",
        "scheduled_arrival_ts",
        "actual_arrival_ts",
        "distance_m",
        "delay_seconds",
    )

    logger.info(
        "stop_arrival_labels: %d labels for %d trips on service_date %s",
        labels_df.height,
        labels_df["trip_id"].n_unique(),
        service_date,
    )

    return labels_df
