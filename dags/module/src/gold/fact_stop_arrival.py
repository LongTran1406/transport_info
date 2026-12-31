"""Gold fact_stop_arrival: one row per bus arrival at a stop."""

import logging
from datetime import date

import polars as pl

from module.src.utils.stop_matching import match_stop_arrivals

logger = logging.getLogger(__name__)


def transform_fact_stop_arrival(
    vehicle_positions_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    stops_df: pl.DataFrame,
    service_date: date,
) -> pl.DataFrame:
    """
    List every stop arrival detected on one service day, with its delay.

    How it is built:

    1. match_stop_arrivals works out when each bus reached each stop: the
       GPS reading closest to the stop, within 50 m and heading the right
       way. The delay is that time minus the scheduled arrival. See
       match_stop_arrivals for the full rule.
    2. Add how full the bus was, taken from the same GPS reading.

    Not every stop of a trip has a row:
    - the first stop never has one, because the bus waits there before
      leaving, so its arrival is not meaningful;
    - a stop has none if no reading was close enough to it.

    Args:
        vehicle_positions_df (pl.DataFrame): Silver vehicle_positions records
            read from the partitions around the service day.
        stop_times_df (pl.DataFrame): Silver stop_times table from the
            selected schedule run, used for the scheduled arrivals.
        stops_df (pl.DataFrame): Silver stops table from the same run, used
            for stop locations.
        service_date (date): Sydney service day to build. A trip belongs to
            the day in its start_date, even if it runs past midnight.

    Returns:
        pl.DataFrame: One row per trip and stop with service_date, trip_id,
            stop_sequence, route_id, stop_id, scheduled_arrival_ts,
            actual_arrival_ts, delay_seconds (positive is late, negative is
            early) and occupancy_status (1 = many seats, 2 = few seats,
            3 = standing room only).

    Example:
        service_date=2026-12-18, trip_id=2642196, stop_sequence=5,
        route_id=2503_80, stop_id=2145520,
        scheduled_arrival_ts=2026-12-18 11:36:00 UTC,
        actual_arrival_ts=2026-12-18 11:39:31 UTC, delay_seconds=211,
        occupancy_status=1
    """

    # --------------------------------------------------
    # 1. ARRIVAL AND DELAY AT EACH STOP
    # --------------------------------------------------

    stop_arrivals_df = match_stop_arrivals(
        vehicle_positions_df,
        stop_times_df,
        stops_df,
        service_date,
    )

    # --------------------------------------------------
    # 2. ADD OCCUPANCY OF THE MATCHED READING
    # --------------------------------------------------

    # actual_arrival_ts is the timestamp of the matched reading, so trip_id
    # and timestamp find that reading again. The same reading can appear in
    # several snapshots, so keep it once: otherwise the join would repeat
    # the arrival.
    occupancy_df = vehicle_positions_df.filter(
        pl.col("start_date") == service_date
    ).select(
        "trip_id",
        pl.col("timestamp").alias("actual_arrival_ts"),
        "occupancy_status",
    ).unique(
        subset=["trip_id", "actual_arrival_ts"],
        keep="last",
        maintain_order=True,
    )

    result_df = stop_arrivals_df.join(
        occupancy_df,
        on=["trip_id", "actual_arrival_ts"],
        how="left",
    )

    logger.info(
        "fact_stop_arrival: %d arrivals for %d trips on service_date %s",
        result_df.height,
        result_df["trip_id"].n_unique(),
        service_date,
    )

    return result_df.select(
        pl.lit(service_date).alias("service_date"),
        "trip_id",
        "stop_sequence",
        "route_id",
        "stop_id",
        "scheduled_arrival_ts",
        "actual_arrival_ts",
        "delay_seconds",
        "occupancy_status",
    ).sort("trip_id", "stop_sequence")
