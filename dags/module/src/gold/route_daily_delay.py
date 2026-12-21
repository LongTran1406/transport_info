"""Gold transformation for the route_daily_delay table."""

import logging
from datetime import date

import polars as pl

from module.src.utils.stop_matching import match_stop_arrivals

logger = logging.getLogger(__name__)


def transform_route_daily_delay(
    vehicle_positions_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    stops_df: pl.DataFrame,
    routes_df: pl.DataFrame,
    service_date: date,
    max_distance_m: float = 50,
    trip_batch_size: int = 2000,
) -> pl.DataFrame:
    """
    Estimate the average arrival delay of each route on one service day.

    The arrival at each stop and its delay come from match_stop_arrivals:
    the time of the GPS reading closest to the stop, if it is within
    max_distance_m, minus the scheduled arrival. The matched stops are then
    averaged per route.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day.
        stop_times_df (pl.DataFrame): Silver stop_times table from the
            selected schedule run.
        stops_df (pl.DataFrame): Silver stops table from the same run, used
            for stop locations.
        routes_df (pl.DataFrame): Silver routes table from the same run, used
            for route names.
        service_date (date): Sydney service day to build, matched against
            start_date.
        max_distance_m (float): Largest distance in metres between a reading
            and a stop that still counts as arriving at the stop.
        trip_batch_size (int): Number of trips paired with their stops at a
            time, to limit memory.

    Returns:
        pl.DataFrame: One row per route with service_date, route_id,
            route_short_name, route_long_name, n_obs, n_trips,
            avg_delay_seconds, median_delay_seconds and sum_delay_seconds.
    """

    # --------------------------------------------------
    # 1. ARRIVAL AND DELAY AT EACH STOP
    # --------------------------------------------------

    stop_arrivals_df = match_stop_arrivals(
        vehicle_positions_df,
        stop_times_df,
        stops_df,
        service_date,
        max_distance_m=max_distance_m,
        trip_batch_size=trip_batch_size,
    )

    # --------------------------------------------------
    # 2. AGGREGATE PER ROUTE
    # --------------------------------------------------

    route_delay_df = stop_arrivals_df.group_by("route_id").agg(
        pl.len().alias("n_obs"),
        pl.col("trip_id").n_unique().alias("n_trips"),
        pl.col("delay_seconds").mean().alias("avg_delay_seconds"),
        pl.col("delay_seconds").median().alias("median_delay_seconds"),
        pl.col("delay_seconds").sum().alias("sum_delay_seconds"),
    )

    # --------------------------------------------------
    # 3. ADD ROUTE NAMES
    # --------------------------------------------------

    result_df = route_delay_df.join(
        routes_df.select("route_id", "route_short_name", "route_long_name"),
        on="route_id",
        how="left",
    )

    logger.info("route_daily_delay: %d routes", result_df.height)

    return result_df.select(
        pl.lit(service_date).alias("service_date"),
        "route_id",
        "route_short_name",
        "route_long_name",
        "n_obs",
        "n_trips",
        "avg_delay_seconds",
        "median_delay_seconds",
        "sum_delay_seconds",
    )
