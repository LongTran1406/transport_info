"""Shared helper for estimating when buses arrived at their stops from GPS."""

import logging
from datetime import date

import polars as pl

from module.src.utils.cleaning import deduplicate_records

logger = logging.getLogger(__name__)

EARTH_RADIUS_M = 6_371_000

# Metres in one degree of latitude (and of longitude at the equator).
METRES_PER_DEGREE = 111_320

SECONDS_PER_DAY = 24 * 60 * 60


def scheduled_arrival_utc(service_date: date) -> pl.Expr:
    """
    Turn the arrival_time text of stop_times rows into UTC timestamps, for
    trips whose start_date in the live feed is service_date.

    arrival_time counts from the start of the service day, and its hours can
    be 24 or more for trips that run past midnight, so it cannot be read as
    a time of day. Instead: service day midnight in Sydney + those seconds,
    then converted to UTC to match the readings' timestamp.

    Trips that START after midnight need one more step. The timetable puts
    them at the end of the previous day (first stop at "24:06:00"), but the
    live feed gives them the new calendar date as start_date (start_time
    "00:06:00"). Their start_date already includes the extra day, so 24
    hours are taken off the whole trip. A trip that starts before midnight
    and runs past it keeps its own date in the feed and is not changed.

    The start of a trip is its earliest arrival_time, so use this on rows
    that have trip_id and still include the trip's first stop. On the two
    daylight-saving change days a time in the skipped or repeated hour can
    be off by an hour; such times are rare and are left as they are.

    Example:
        service_date 2026-12-05, arrival_time "23:57:00"
        -> 2026-12-05 12:57:00 UTC
        service_date 2026-12-05, arrival_time "25:10:00"
        -> 2026-12-05 14:10:00 UTC (01:10 on 6 Dec in Sydney), if the
           trip started before midnight
        service_date 2026-12-06, arrival_time "24:10:00", on a trip whose
        first stop is at "24:06:00"
        -> 2026-12-05 13:10:00 UTC (00:10 on 6 Dec in Sydney)
    """

    time_parts = pl.col("arrival_time").str.split(":")

    arrival_seconds = (
        time_parts.list.get(0).cast(pl.Int64) * 3600
        + time_parts.list.get(1).cast(pl.Int64) * 60
        + time_parts.list.get(2).cast(pl.Int64)
    )

    # Trips that start after midnight: take off the day that start_date
    # already includes.
    starts_after_midnight = (
        arrival_seconds.min().over("trip_id") >= SECONDS_PER_DAY
    )

    arrival_seconds = pl.when(
        starts_after_midnight
    ).then(arrival_seconds - SECONDS_PER_DAY).otherwise(arrival_seconds)

    return (
        pl.lit(service_date).cast(pl.Datetime("us"))
        + pl.duration(seconds=arrival_seconds)
    ).dt.replace_time_zone(
        "Australia/Sydney",
        ambiguous="earliest",
        non_existent="null",
    ).dt.convert_time_zone("UTC")


def distance_m(
    lat_column: str,
    lon_column: str,
    other_lat_column: str,
    other_lon_column: str,
) -> pl.Expr:
    """
    Straight-line distance in metres between two points given as columns of
    latitude and longitude in degrees (haversine formula).

    Example:
        distance_m("latitude", "longitude", "stop_lat", "stop_lon")
        for a bus at (-33.8700, 151.2070) and a stop at (-33.8703, 151.2070)
        -> about 33.4
    """

    lat1 = pl.col(lat_column).radians()
    lat2 = pl.col(other_lat_column).radians()
    half_dlat = (pl.col(other_lat_column) - pl.col(lat_column)).radians() / 2
    half_dlon = (pl.col(other_lon_column) - pl.col(lon_column)).radians() / 2

    return (
        2 * EARTH_RADIUS_M
        * (
            half_dlat.sin().pow(2)
            + lat1.cos() * lat2.cos() * half_dlon.sin().pow(2)
        ).sqrt().arcsin()
    )


def bearing_deg(
    lat_column: str,
    lon_column: str,
    other_lat_column: str,
    other_lon_column: str,
) -> pl.Expr:
    """
    Compass direction in degrees from one point to another (0 = north,
    90 = east, 180 = south, 270 = west), given as columns of latitude and
    longitude in degrees.

    How: the metres moved north and east are worked out as if the ground
    were flat, which is accurate over the few hundred metres between stops,
    and atan2(east, north) turns them into an angle from north. Null when
    both points are the same, as there is then no direction.

    Example:
        From (-33.787471, 151.196668) to (-33.785311, 151.200698):
        240 m north and 373 m east -> about 57 (north-east)
    """

    north_m = (
        (pl.col(other_lat_column) - pl.col(lat_column)) * METRES_PER_DEGREE
    )

    # A degree of longitude gets narrower away from the equator.
    east_m = (
        (pl.col(other_lon_column) - pl.col(lon_column))
        * METRES_PER_DEGREE
        * pl.col(lat_column).radians().cos()
    )

    return pl.when(
        (north_m == 0) & (east_m == 0)
    ).then(None).otherwise(
        (pl.arctan2(east_m, north_m).degrees() + 360) % 360
    )


def match_stop_arrivals(
    vehicle_positions_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    stops_df: pl.DataFrame,
    service_date: date,
    max_distance_m: float = 50,
    max_angle_deg: float = 90,
    trip_batch_size: int = 2000,
) -> pl.DataFrame:
    """
    Estimate when each bus arrived at each stop of its trip on one service
    day, from its GPS readings.

    TfNSW bus vehicle_positions do not say which stop a bus is at
    (current_stop_sequence, stop_id and current_status are never sent), so
    arrivals are worked out from position instead:

    1. Keep the readings of the service day, each reading once.
    2. Take the stops of the trips seen on the road, with each stop's
       location, its scheduled arrival as a UTC timestamp, and the trip's
       direction of travel there: the compass direction from the previous
       stop to the next one (from the stop itself at the first and last
       stop). The first stop of a trip is then left out, because the bus
       waits there before leaving, so its closest reading is not an
       arrival.
    3. Pair every reading of a trip with every stop of that trip. A pair
       counts only if the reading is within max_distance_m of the stop AND
       the bus is heading the same way as the trip at that stop (its
       bearing within max_angle_deg of the stop's direction). The direction
       check matters on loop routes, which pass the same street on the way
       out and on the way back: a reading from the way back, on the other
       side of the road, points the opposite way and does not count for the
       stop on the way out. When the bus's bearing is 0 (it can mean "not
       sent") or a direction is missing, only the distance is checked. For
       each stop the closest counting reading is the actual arrival.
    4. Delay is actual arrival minus scheduled arrival: positive is late,
       negative is early.

    Stops the bus passed between two readings without one falling within
    max_distance_m get no row.

    Not handled: a trip that passes the same stop twice heading the same
    way (round a block and back) can give both visits the same reading.

    Used by Gold route_daily_delay (averaged per route) and by the ML
    stop_arrival_labels (one label per stop), so both use the same rule.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day. Needs
            start_date, trip_id, route_id, vehicle_id, timestamp, latitude,
            longitude and bearing.
        stop_times_df (pl.DataFrame): Silver stop_times table from the
            selected schedule run. Needs trip_id, stop_sequence, stop_id and
            arrival_time.
        stops_df (pl.DataFrame): Silver stops table from the same run. Needs
            stop_id, stop_lat and stop_lon.
        service_date (date): Sydney service day to match, compared with
            start_date.
        max_distance_m (float): Largest distance in metres between a reading
            and a stop that still counts as arriving at the stop.
        max_angle_deg (float): Largest difference in degrees between the
            bus's bearing and the trip's direction at the stop that still
            counts as heading the same way.
        trip_batch_size (int): Number of trips paired with their stops at a
            time, to limit memory.

    Returns:
        pl.DataFrame: One row per matched trip and stop with trip_id,
            route_id, stop_sequence, stop_id, scheduled_arrival_ts,
            actual_arrival_ts, distance_m and delay_seconds.

    Example:
        Trip 2803662 is scheduled at stop 202425 (stop_sequence 5) at
        "23:57:00" on service day 2026-12-05, which is 12:57:00 UTC. Its
        reading at 13:03:25 UTC is 32 m from the stop, the closest of its
        readings, so the row is:

        trip_id=2803662, route_id=2509_350, stop_sequence=5,
        stop_id=202425, scheduled_arrival_ts=2026-12-05 12:57:00 UTC,
        actual_arrival_ts=2026-12-05 13:03:25 UTC, distance_m=32.1,
        delay_seconds=385
    """

    # --------------------------------------------------
    # 1. VEHICLE READINGS FOR THE SERVICE DAY, EACH ONCE
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & pl.col("route_id").is_not_null()
        & pl.col("trip_id").is_not_null()
    )

    # The feed can return the same reading in several pulls when a bus has
    # not sent a new position, so keep each vehicle_id + timestamp once.
    readings_df = deduplicate_records(
        day_df,
        key_columns=["vehicle_id", "timestamp"],
    ).select(
        "trip_id",
        "route_id",
        "timestamp",
        "latitude",
        "longitude",
        "bearing",
    )

    trip_ids = readings_df["trip_id"].unique().sort()

    logger.info(
        "match_stop_arrivals: %d readings after removing repeats, %d trips, for service_date %s",
        readings_df.height,
        len(trip_ids),
        service_date,
    )

    # --------------------------------------------------
    # 2. STOPS OF THOSE TRIPS, WITH LOCATION AND SCHEDULED ARRIVAL
    # --------------------------------------------------

    # Only trips seen on the road. The scheduled arrival is worked out here,
    # while every trip still has its first stop.
    trip_stops_df = stop_times_df.filter(
        pl.col("trip_id").is_in(trip_ids.implode())
        & pl.col("arrival_time").is_not_null()
    ).select(
        "trip_id",
        "stop_sequence",
        "stop_id",
        scheduled_arrival_utc(service_date).alias("scheduled_arrival_ts"),
    )

    trip_stops_df = trip_stops_df.join(
        stops_df.select("stop_id", "stop_lat", "stop_lon"),
        on="stop_id",
        how="inner",
    )

    # Direction of travel at each stop: from the previous stop to the next
    # one. At the first and last stop the stop itself stands in for the
    # missing neighbour. Worked out before stop 1 is removed, because stop 2
    # needs it as its previous stop.
    trip_stops_df = trip_stops_df.sort("trip_id", "stop_sequence").with_columns(
        pl.col("stop_lat").shift(1).over("trip_id")
        .fill_null(pl.col("stop_lat")).alias("prev_stop_lat"),
        pl.col("stop_lon").shift(1).over("trip_id")
        .fill_null(pl.col("stop_lon")).alias("prev_stop_lon"),
        pl.col("stop_lat").shift(-1).over("trip_id")
        .fill_null(pl.col("stop_lat")).alias("next_stop_lat"),
        pl.col("stop_lon").shift(-1).over("trip_id")
        .fill_null(pl.col("stop_lon")).alias("next_stop_lon"),
    ).with_columns(
        bearing_deg(
            "prev_stop_lat", "prev_stop_lon", "next_stop_lat", "next_stop_lon"
        ).alias("stop_bearing")
    ).drop(
        "prev_stop_lat", "prev_stop_lon", "next_stop_lat", "next_stop_lon"
    )

    # Not the first stop: the bus waits there before leaving, so the
    # closest reading is not its arrival.
    trip_stops_df = trip_stops_df.filter(pl.col("stop_sequence") > 1)

    logger.info(
        "match_stop_arrivals: %d scheduled stop arrivals to match",
        trip_stops_df.height,
    )

    # --------------------------------------------------
    # 3. PAIR READINGS WITH STOPS AND KEEP THE CLOSEST
    # --------------------------------------------------

    # Angle between the bus's heading and the trip's direction at the stop,
    # the short way round (350 vs 10 is 20, not 340).
    angle_diff = (pl.col("bearing") - pl.col("stop_bearing")).abs()
    angle_diff = pl.when(
        angle_diff > 180
    ).then(360 - angle_diff).otherwise(angle_diff)

    # Bearing 0 can mean the bus did not send one, so it is not checked.
    same_direction = (
        (pl.col("bearing") == 0)
        | pl.col("bearing").is_null()
        | pl.col("stop_bearing").is_null()
        | (angle_diff <= max_angle_deg)
    )

    stop_arrival_batches = []

    # Every reading of a trip is paired with every stop of that trip, which
    # is many rows for a whole day, so it is done a batch of trips at a time.
    # At least one batch, so an empty day still gives a table with the right
    # columns.
    for offset in range(0, max(len(trip_ids), 1), trip_batch_size):

        batch_trip_ids = trip_ids.slice(offset, trip_batch_size).implode()

        pairs_df = trip_stops_df.filter(
            pl.col("trip_id").is_in(batch_trip_ids)
        ).join(
            readings_df.filter(pl.col("trip_id").is_in(batch_trip_ids)),
            on="trip_id",
            how="inner",
        ).with_columns(
            distance_m(
                "latitude", "longitude", "stop_lat", "stop_lon"
            ).alias("distance_m")
        ).filter(
            (pl.col("distance_m") <= max_distance_m) & same_direction
        )

        # Closest reading for each trip and stop.
        stop_arrival_batches.append(
            pairs_df.sort("distance_m")
            .group_by(["trip_id", "stop_sequence"])
            .first()
        )

    stop_arrivals_df = pl.concat(stop_arrival_batches)

    # --------------------------------------------------
    # 4. DELAY = ACTUAL ARRIVAL - SCHEDULED ARRIVAL
    # --------------------------------------------------

    stop_arrivals_df = stop_arrivals_df.rename(
        {"timestamp": "actual_arrival_ts"}
    ).with_columns(
        (pl.col("actual_arrival_ts") - pl.col("scheduled_arrival_ts"))
        .dt.total_seconds()
        .alias("delay_seconds")
    )

    logger.info(
        "match_stop_arrivals: %d stop arrivals matched within %s m and %s degrees",
        stop_arrivals_df.height,
        max_distance_m,
        max_angle_deg,
    )

    return stop_arrivals_df.select(
        "trip_id",
        "route_id",
        "stop_sequence",
        "stop_id",
        "scheduled_arrival_ts",
        "actual_arrival_ts",
        "distance_m",
        "delay_seconds",
    )
