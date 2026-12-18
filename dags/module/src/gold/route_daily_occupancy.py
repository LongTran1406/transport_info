"""Gold transformation for the route_daily_occupancy table."""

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


def transform_route_daily_occupancy(
    vehicle_positions_df: pl.DataFrame,
    routes_df: pl.DataFrame,
    service_date: date,
) -> pl.DataFrame:
    """
    Measure how often each route's buses were crowded on one service day.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day.
        routes_df (pl.DataFrame): Silver routes table from the selected
            schedule run, used for route names.
        service_date (date): Sydney service day to build, matched against
            start_date.

    Returns:
        pl.DataFrame: One row per route with service_date, route_id,
            route_short_name, route_long_name, n_obs, n_many_seats,
            n_few_seats, n_standing and crowded_share.
    """

    # --------------------------------------------------
    # 1. KEEP TRIPS THAT STARTED ON THE SERVICE DAY
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & pl.col("route_id").is_not_null()
    )

    # --------------------------------------------------
    # 2. COUNT EACH READING ONCE
    # --------------------------------------------------

    # The poller saves every 30 s, but a bus does not always send a new
    # reading in that time, so the same reading can appear in several
    # snapshots. One reading = one vehicle at one timestamp.
    readings_df = deduplicate_records(
        day_df,
        key_columns=["vehicle_id", "timestamp"],
    )

    logger.info(
        "route_daily_occupancy: %d readings, %d after removing repeats, for service_date %s",
        day_df.height,
        readings_df.height,
        service_date,
    )

    # --------------------------------------------------
    # 3. COUNT READINGS PER OCCUPANCY LEVEL
    # --------------------------------------------------

    readings_df = readings_df.filter(
        pl.col("occupancy_status").is_in([
            MANY_SEATS_AVAILABLE,
            FEW_SEATS_AVAILABLE,
            STANDING_ROOM_ONLY,
        ])
    )

    occupancy_df = readings_df.group_by("route_id").agg(
        pl.len().alias("n_obs"),
        (pl.col("occupancy_status") == MANY_SEATS_AVAILABLE).sum().alias("n_many_seats"),
        (pl.col("occupancy_status") == FEW_SEATS_AVAILABLE).sum().alias("n_few_seats"),
        (pl.col("occupancy_status") == STANDING_ROOM_ONLY).sum().alias("n_standing"),
    )

    # Share of readings where the bus had few seats or standing room only.
    occupancy_df = occupancy_df.with_columns(
        (
            (pl.col("n_few_seats") + pl.col("n_standing")) / pl.col("n_obs")
        ).alias("crowded_share")
    )

    # --------------------------------------------------
    # 4. ADD ROUTE NAMES
    # --------------------------------------------------

    result_df = occupancy_df.join(
        routes_df.select("route_id", "route_short_name", "route_long_name"),
        on="route_id",
        how="left",
    )

    logger.info(
        "route_daily_occupancy: %d routes from %d readings with occupancy data",
        result_df.height,
        readings_df.height,
    )

    return result_df.select(
        pl.lit(service_date).alias("service_date"),
        "route_id",
        "route_short_name",
        "route_long_name",
        "n_obs",
        "n_many_seats",
        "n_few_seats",
        "n_standing",
        "crowded_share",
    )
