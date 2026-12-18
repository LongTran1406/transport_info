"""Gold transformation for the route_daily_trips table."""

import logging
from datetime import date

import polars as pl

logger = logging.getLogger(__name__)


def transform_route_daily_trips(
    vehicle_positions_df: pl.DataFrame,
    routes_df: pl.DataFrame,
    service_date: date,
) -> pl.DataFrame:
    """
    Count the distinct trips that ran on each route on one service day.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day.
        routes_df (pl.DataFrame): Silver routes table from the selected
            schedule run, used for route names.
        service_date (date): Sydney service day to build. A trip belongs to
            the day in its start_date, even if it runs past midnight.

    Returns:
        pl.DataFrame: One row per route with service_date, route_id,
            route_short_name, route_long_name and trips_seen.
    """

    # --------------------------------------------------
    # 1. KEEP TRIPS THAT STARTED ON THE SERVICE DAY
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & pl.col("route_id").is_not_null()
        & pl.col("trip_id").is_not_null()
    )

    logger.info(
        "route_daily_trips: %d vehicle readings for service_date %s",
        day_df.height,
        service_date,
    )

    # --------------------------------------------------
    # 2. COUNT EACH TRIP ONCE PER ROUTE
    # --------------------------------------------------

    trip_counts_df = day_df.group_by("route_id").agg(
        pl.col("trip_id").n_unique().alias("trips_seen")
    )

    # --------------------------------------------------
    # 3. ADD ROUTE NAMES
    # --------------------------------------------------

    # Left join keeps a route that ran even if it is missing from the schedule.
    result_df = trip_counts_df.join(
        routes_df.select("route_id", "route_short_name", "route_long_name"),
        on="route_id",
        how="left",
    )

    logger.info(
        "route_daily_trips: %d routes, %d routes without a name in the schedule",
        result_df.height,
        result_df["route_short_name"].null_count(),
    )

    return result_df.select(
        pl.lit(service_date).alias("service_date"),
        "route_id",
        "route_short_name",
        "route_long_name",
        "trips_seen",
    )
