"""Gold fact_trip: one row per trip that ran on a service day."""

import logging
from datetime import date

import polars as pl

from module.src.utils.cleaning import deduplicate_records

logger = logging.getLogger(__name__)

# GTFS-realtime OccupancyStatus codes that TfNSW sends with real data.
# 7 (NO_DATA_AVAILABLE) and nulls are left out of every count.
MANY_SEATS_AVAILABLE = 1
FEW_SEATS_AVAILABLE = 2
STANDING_ROOM_ONLY = 3


def transform_fact_trip(
    vehicle_positions_df: pl.DataFrame,
    trips_df: pl.DataFrame,
    service_date: date,
) -> pl.DataFrame:
    """
    Summarise each trip seen on the road on one service day.

    How it is built:

    1. Keep the readings of trips that started on the service day, each
       reading once. The poller saves every 30 s, but a bus does not always
       send a new reading in that time, so the same reading can appear in
       several snapshots.
    2. Group the readings by trip: when the bus was first and last seen, and
       how many readings had each occupancy level.
    3. Add the destination shown on the bus (headsign) from the timetable.

    A planned trip that no bus reported has no row here. That does not prove
    it was cancelled: the bus may have run without sending data.

    first_seen_ts and last_seen_ts are not the exact departure and arrival:
    a bus often starts reporting while it waits at the first stop.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day.
        trips_df (pl.DataFrame): Silver trips table from the selected
            schedule run, used for the headsign.
        service_date (date): Sydney service day to build. A trip belongs to
            the day in its start_date, even if it runs past midnight.

    Returns:
        pl.DataFrame: One row per trip with service_date, trip_id, route_id,
            direction_id, trip_headsign, start_time, first_seen_ts,
            last_seen_ts, n_many_seats, n_few_seats and n_standing.

    Example:
        service_date=2026-12-18, trip_id=2642196, route_id=2503_80,
        direction_id=0, trip_headsign=Liverpool Stn, start_time=22:30:00,
        first_seen_ts=2026-12-18 11:24:34 UTC,
        last_seen_ts=2026-12-18 12:21:45 UTC,
        n_many_seats=106, n_few_seats=0, n_standing=0
    """

    # --------------------------------------------------
    # 1. READINGS OF THE SERVICE DAY, EACH ONCE
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & pl.col("route_id").is_not_null()
        & pl.col("trip_id").is_not_null()
    )

    # One reading = one vehicle at one timestamp.
    readings_df = deduplicate_records(
        day_df,
        key_columns=["vehicle_id", "timestamp"],
    )

    logger.info(
        "fact_trip: %d readings, %d after removing repeats, for service_date %s",
        day_df.height,
        readings_df.height,
        service_date,
    )

    # --------------------------------------------------
    # 2. ONE ROW PER TRIP
    # --------------------------------------------------

    # Route, direction and start time are the same in every reading of a
    # trip, so the first one is enough.
    trip_summary_df = readings_df.group_by("trip_id").agg(
        pl.col("route_id").first(),
        pl.col("direction_id").first(),
        pl.col("start_time").first(),
        pl.col("timestamp").min().alias("first_seen_ts"),
        pl.col("timestamp").max().alias("last_seen_ts"),
        (pl.col("occupancy_status") == MANY_SEATS_AVAILABLE).sum().alias("n_many_seats"),
        (pl.col("occupancy_status") == FEW_SEATS_AVAILABLE).sum().alias("n_few_seats"),
        (pl.col("occupancy_status") == STANDING_ROOM_ONLY).sum().alias("n_standing"),
    )

    # --------------------------------------------------
    # 3. ADD HEADSIGN
    # --------------------------------------------------

    # Left join keeps a trip that ran even if it is missing from the schedule.
    result_df = trip_summary_df.join(
        trips_df.select("trip_id", "trip_headsign"),
        on="trip_id",
        how="left",
    )

    logger.info(
        "fact_trip: %d trips, %d without a headsign in the schedule",
        result_df.height,
        result_df["trip_headsign"].null_count(),
    )

    return result_df.select(
        pl.lit(service_date).alias("service_date"),
        "trip_id",
        "route_id",
        "direction_id",
        "trip_headsign",
        "start_time",
        "first_seen_ts",
        "last_seen_ts",
        "n_many_seats",
        "n_few_seats",
        "n_standing",
    ).sort("trip_id")
