"""Gold transformation for the route_daily_delay table."""

import logging
from datetime import date

import polars as pl

from module.src.utils.cleaning import deduplicate_records

logger = logging.getLogger(__name__)

EARTH_RADIUS_M = 6_371_000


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

    The actual arrival at a stop is the time of the GPS reading closest to
    that stop, if it is within max_distance_m. Delay is actual arrival minus
    scheduled arrival.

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
    # 1. VEHICLE READINGS FOR THE SERVICE DAY, EACH ONCE
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & pl.col("route_id").is_not_null()
        & pl.col("trip_id").is_not_null()
    )

    readings_df = deduplicate_records(
        day_df,
        key_columns=["vehicle_id", "timestamp"],
    ).select(
        "trip_id",
        "route_id",
        "timestamp",
        "latitude",
        "longitude",
    )

    trip_ids = readings_df["trip_id"].unique().sort()

    logger.info(
        "route_daily_delay: %d readings after removing repeats, %d trips, for service_date %s",
        readings_df.height,
        len(trip_ids),
        service_date,
    )

    # --------------------------------------------------
    # 2. STOPS OF THOSE TRIPS, WITH LOCATION AND SCHEDULED ARRIVAL
    # --------------------------------------------------

    # Only trips seen on the road, and not the first stop: the bus waits
    # there before leaving, so the closest reading is not its arrival.
    trip_stops_df = stop_times_df.filter(
        pl.col("trip_id").is_in(trip_ids.implode())
        & (pl.col("stop_sequence") > 1)
        & pl.col("arrival_time").is_not_null()
    ).select(
        "trip_id",
        "stop_sequence",
        "stop_id",
        "arrival_time",
    )

    trip_stops_df = trip_stops_df.join(
        stops_df.select("stop_id", "stop_lat", "stop_lon"),
        on="stop_id",
        how="inner",
    )

    # "17:49:00" -> seconds after the start of the service day. Hours can be
    # 24 or more for trips that run past midnight, so it cannot be read as a
    # time of day.
    time_parts = pl.col("arrival_time").str.split(":")

    arrival_seconds = (
        time_parts.list.get(0).cast(pl.Int64) * 3600
        + time_parts.list.get(1).cast(pl.Int64) * 60
        + time_parts.list.get(2).cast(pl.Int64)
    )

    # Service day midnight in Sydney time plus those seconds, then UTC to
    # match the readings' timestamp. On the two daylight-saving change days
    # a time in the skipped or repeated hour can be off by an hour; such
    # times are rare and are left as they are.
    trip_stops_df = trip_stops_df.with_columns(
        (
            pl.lit(service_date).cast(pl.Datetime("us"))
            + pl.duration(seconds=arrival_seconds)
        )
        .dt.replace_time_zone(
            "Australia/Sydney",
            ambiguous="earliest",
            non_existent="null",
        )
        .dt.convert_time_zone("UTC")
        .alias("scheduled_arrival")
    ).drop("arrival_time")

    logger.info(
        "route_daily_delay: %d scheduled stop arrivals to match",
        trip_stops_df.height,
    )

    # --------------------------------------------------
    # 3. PAIR READINGS WITH STOPS AND KEEP THE CLOSEST
    # --------------------------------------------------

    # Every reading of a trip is paired with every stop of that trip, which
    # is many rows for a whole day, so it is done a batch of trips at a time.
    lat1 = pl.col("latitude").radians()
    lat2 = pl.col("stop_lat").radians()
    half_dlat = (pl.col("stop_lat") - pl.col("latitude")).radians() / 2
    half_dlon = (pl.col("stop_lon") - pl.col("longitude")).radians() / 2

    distance_m = (
        2 * EARTH_RADIUS_M
        * (
            half_dlat.sin().pow(2)
            + lat1.cos() * lat2.cos() * half_dlon.sin().pow(2)
        ).sqrt().arcsin()
    )

    stop_arrival_batches = []

    # At least one batch, so an empty day still gives a table with the
    # right columns.
    for offset in range(0, max(len(trip_ids), 1), trip_batch_size):

        batch_trip_ids = trip_ids.slice(offset, trip_batch_size).implode()

        pairs_df = trip_stops_df.filter(
            pl.col("trip_id").is_in(batch_trip_ids)
        ).join(
            readings_df.filter(pl.col("trip_id").is_in(batch_trip_ids)),
            on="trip_id",
            how="inner",
        ).with_columns(
            distance_m.alias("distance_m")
        ).filter(
            pl.col("distance_m") <= max_distance_m
        )

        # Closest reading for each trip and stop.
        stop_arrival_batches.append(
            pairs_df.sort("distance_m")
            .group_by(["trip_id", "stop_sequence"])
            .first()
        )

    stop_arrivals_df = pl.concat(stop_arrival_batches)

    stop_arrivals_df = stop_arrivals_df.with_columns(
        (pl.col("timestamp") - pl.col("scheduled_arrival"))
        .dt.total_seconds()
        .alias("delay_seconds")
    )

    logger.info(
        "route_daily_delay: %d stop arrivals matched within %s m",
        stop_arrivals_df.height,
        max_distance_m,
    )

    # --------------------------------------------------
    # 4. AGGREGATE PER ROUTE
    # --------------------------------------------------

    route_delay_df = stop_arrivals_df.group_by("route_id").agg(
        pl.len().alias("n_obs"),
        pl.col("trip_id").n_unique().alias("n_trips"),
        pl.col("delay_seconds").mean().alias("avg_delay_seconds"),
        pl.col("delay_seconds").median().alias("median_delay_seconds"),
        pl.col("delay_seconds").sum().alias("sum_delay_seconds"),
    )

    # --------------------------------------------------
    # 5. ADD ROUTE NAMES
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
