"""ML transformation for the ml_training_set table."""

import logging
from datetime import date

import polars as pl

from module.src.utils.cleaning import deduplicate_records
from module.src.utils.stop_matching import distance_m, scheduled_arrival_utc

logger = logging.getLogger(__name__)


def transform_ml_training_set(
    vehicle_positions_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    stops_df: pl.DataFrame,
    labels_df: pl.DataFrame,
    service_date: date,
    minutes_before_start: int = 5,
    trip_batch_size: int = 2000,
) -> pl.DataFrame:
    """
    Build the training rows for the arrival-delay model for one service day.

    The model answers: "a bus is here now; how late will it be at a stop
    further along its trip?" Each row is one such question, asked at the
    time of one GPS reading, for one stop the bus has not reached yet, with
    the answer (the delay actually seen there) taken from the labels.

    How the rows are built:

    1. Readings: those of the service day's scheduled trips, each vehicle
       reading once (same filter as the labels).
    2. Trip stops: every stop of those trips, with its location and its
       scheduled arrival as a UTC timestamp. Stop 1's scheduled time is the
       trip's start.
    3. 5-minute rule: drop readings taken more than minutes_before_start
       before the trip's scheduled start. Real-time prediction only predicts
       for those trips, so training uses the same rule.
    4. Where the bus is, at the time of each reading: the trip's latest
       label whose actual arrival is at or before the reading. Its stop
       gives last_stop_sequence and its delay gives current_delay_seconds.
       Only labels already reached are used, so a row never sees the future.
       Before the bus is matched at any stop, last_stop_sequence is 1 (the
       start) and current_delay_seconds is 0.
    5. Distance to the next stop: from the reading to stop
       last_stop_sequence + 1, using the schedule's location, so it works
       even when that stop has no label. TfNSW numbers each trip's stops
       1, 2, 3, ... with no gaps.
    6. Targets: each reading is paired with every label of its trip that is
       further along (stop_sequence > last_stop_sequence) and reached after
       the reading. Each pair is one row; the label's delay is the answer,
       arrival_delay_seconds. Stops without a label cannot be targets.

    Steps 4 to 6 make many rows (every reading times every stop ahead), so
    they are done a batch of trips at a time.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day. Needs
            start_date, schedule_relationship, trip_id, route_id, vehicle_id,
            timestamp, latitude, longitude and occupancy_status.
        stop_times_df (pl.DataFrame): Silver stop_times table from the
            selected schedule run. Needs trip_id, stop_sequence, stop_id and
            arrival_time.
        stops_df (pl.DataFrame): Silver stops table from the same run. Needs
            stop_id, stop_lat and stop_lon.
        labels_df (pl.DataFrame): Gold stop_arrival_labels of the same
            service day. Needs trip_id, stop_sequence, stop_id,
            scheduled_arrival_ts, actual_arrival_ts and delay_seconds.
        service_date (date): Sydney service day to build, matched against
            start_date.
        minutes_before_start (int): How long before a trip's scheduled start
            its readings are used.
        trip_batch_size (int): Number of trips turned into rows at a time,
            to limit memory.

    Returns:
        pl.DataFrame: One row per service_date + trip_id + time +
            target_stop_sequence, with the columns route_id, target_stop_id,
            trip_started, last_stop_sequence, current_delay_seconds,
            stops_ahead, minutes_until_scheduled_arrival,
            distance_to_next_stop_m, occupancy_status, hour_of_day,
            day_of_week and arrival_delay_seconds.

    Example:
        Trip 2803662 has labels at stops 2, 3, 5, 6, 7, ... At stop 3 the bus
        arrived at 13:02:23 UTC with a delay of 383 s. Its reading at that
        time, 228 m from stop 4, gives (among others):

        time=13:02:23, target_stop_sequence=5, last_stop_sequence=3,
        current_delay_seconds=383, stops_ahead=2,
        minutes_until_scheduled_arrival=-5.4,
        distance_to_next_stop_m=228, arrival_delay_seconds=385

        time=13:02:23, target_stop_sequence=6, ... stops_ahead=3,
        arrival_delay_seconds=389
    """

    # --------------------------------------------------
    # 1. READINGS OF THE SERVICE DAY'S SCHEDULED TRIPS, EACH ONCE
    # --------------------------------------------------

    day_df = vehicle_positions_df.filter(
        (pl.col("start_date") == service_date)
        & (pl.col("schedule_relationship") == 0)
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
        pl.col("timestamp").alias("time"),
        "latitude",
        "longitude",
        "occupancy_status",
    )

    trip_ids = readings_df["trip_id"].unique().sort()

    logger.info(
        "ml_training_set: %d readings after removing repeats, %d trips, for service_date %s",
        readings_df.height,
        len(trip_ids),
        service_date,
    )

    # --------------------------------------------------
    # 2. STOPS OF THOSE TRIPS, WITH LOCATION AND SCHEDULED ARRIVAL
    # --------------------------------------------------

    trip_stops_df = stop_times_df.filter(
        pl.col("trip_id").is_in(trip_ids.implode())
        & pl.col("arrival_time").is_not_null()
    ).select(
        "trip_id",
        "stop_sequence",
        "stop_id",
        "arrival_time",
    ).join(
        stops_df.select("stop_id", "stop_lat", "stop_lon"),
        on="stop_id",
        how="inner",
    ).with_columns(
        scheduled_arrival_utc(service_date).alias("scheduled_arrival_ts")
    ).drop("arrival_time")

    # Stop 1's scheduled time is when the trip is due to start.
    trip_starts_df = trip_stops_df.filter(
        pl.col("stop_sequence") == 1
    ).select(
        "trip_id",
        pl.col("scheduled_arrival_ts").alias("scheduled_start_ts"),
    )

    # --------------------------------------------------
    # 3. 5-MINUTE RULE
    # --------------------------------------------------

    readings_df = readings_df.join(
        trip_starts_df,
        on="trip_id",
        how="inner",
    ).filter(
        pl.col("time")
        >= pl.col("scheduled_start_ts")
        - pl.duration(minutes=minutes_before_start)
    ).with_columns(
        (pl.col("time") >= pl.col("scheduled_start_ts")).alias("trip_started")
    ).drop("scheduled_start_ts")

    logger.info(
        "ml_training_set: %d readings from %d minutes before their trip's start",
        readings_df.height,
        minutes_before_start,
    )

    # --------------------------------------------------
    # 4. WHERE THE BUS IS AT EACH READING
    # --------------------------------------------------

    # For each reading, the trip's latest label reached at or before it
    # (join_asof with the default "backward" strategy). Both sides must be
    # sorted by time. They are sorted just before, and Polars cannot check
    # it when "by" is used, so the check is turned off to avoid a warning.
    reached_df = labels_df.select(
        "trip_id",
        pl.col("actual_arrival_ts").alias("reached_ts"),
        pl.col("stop_sequence").alias("last_stop_sequence"),
        pl.col("delay_seconds").alias("current_delay_seconds"),
    # Two labels can share an arrival time (one reading closest to two
    # stops). Sorting by stop as well makes the later stop win every time,
    # instead of either one at random.
    ).sort(["reached_ts", "last_stop_sequence"])

    readings_df = readings_df.sort("time").join_asof(
        reached_df,
        left_on="time",
        right_on="reached_ts",
        by="trip_id",
        check_sortedness=False,
    ).with_columns(
        pl.col("last_stop_sequence").fill_null(1),
        pl.col("current_delay_seconds").fill_null(0),
    ).drop("reached_ts")

    # --------------------------------------------------
    # 5. DISTANCE TO THE NEXT STOP
    # --------------------------------------------------

    next_stops_df = trip_stops_df.select(
        "trip_id",
        (pl.col("stop_sequence") - 1).alias("last_stop_sequence"),
        pl.col("stop_lat").alias("next_stop_lat"),
        pl.col("stop_lon").alias("next_stop_lon"),
    )

    # Left join: after the last stop there is no next stop, and the
    # distance is null. Such readings have no stop ahead, so step 6 gives
    # them no rows anyway.
    readings_df = readings_df.join(
        next_stops_df,
        on=["trip_id", "last_stop_sequence"],
        how="left",
    ).with_columns(
        distance_m(
            "latitude", "longitude", "next_stop_lat", "next_stop_lon"
        ).alias("distance_to_next_stop_m")
    ).drop("latitude", "longitude", "next_stop_lat", "next_stop_lon")

    # --------------------------------------------------
    # 6. ONE ROW PER READING AND LABELLED STOP AHEAD
    # --------------------------------------------------

    targets_df = labels_df.select(
        "trip_id",
        pl.col("stop_sequence").alias("target_stop_sequence"),
        pl.col("stop_id").alias("target_stop_id"),
        "scheduled_arrival_ts",
        "actual_arrival_ts",
        pl.col("delay_seconds").alias("arrival_delay_seconds"),
    )

    # Hour and weekday in Sydney time, where the timetable patterns are.
    local_time = pl.col("time").dt.convert_time_zone("Australia/Sydney")

    training_batches = []

    # Every reading of a trip is paired with every labelled stop ahead,
    # which is many rows for a whole day, so it is done a batch of trips at
    # a time. At least one batch, so an empty day still gives a table with
    # the right columns.
    for offset in range(0, max(len(trip_ids), 1), trip_batch_size):

        batch_trip_ids = trip_ids.slice(offset, trip_batch_size).implode()

        batch_df = readings_df.filter(
            pl.col("trip_id").is_in(batch_trip_ids)
        ).join(
            targets_df.filter(pl.col("trip_id").is_in(batch_trip_ids)),
            on="trip_id",
            how="inner",
        ).filter(
            (pl.col("target_stop_sequence") > pl.col("last_stop_sequence"))
            & (pl.col("actual_arrival_ts") > pl.col("time"))
        ).with_columns(
            (pl.col("target_stop_sequence") - pl.col("last_stop_sequence"))
            .alias("stops_ahead"),
            ((pl.col("scheduled_arrival_ts") - pl.col("time"))
             .dt.total_seconds() / 60)
            .alias("minutes_until_scheduled_arrival"),
            local_time.dt.hour().alias("hour_of_day"),
            # 1 = Monday ... 7 = Sunday.
            local_time.dt.weekday().alias("day_of_week"),
        )

        training_batches.append(
            batch_df.select(
                pl.lit(service_date).alias("service_date"),
                "trip_id",
                "time",
                "target_stop_sequence",
                "route_id",
                "target_stop_id",
                "trip_started",
                "last_stop_sequence",
                "current_delay_seconds",
                "stops_ahead",
                "minutes_until_scheduled_arrival",
                "distance_to_next_stop_m",
                "occupancy_status",
                "hour_of_day",
                "day_of_week",
                "arrival_delay_seconds",
            )
        )

    training_df = pl.concat(training_batches)

    logger.info(
        "ml_training_set: %d rows for %d trips on service_date %s",
        training_df.height,
        training_df["trip_id"].n_unique(),
        service_date,
    )

    return training_df
