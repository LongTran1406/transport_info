
"""GTFS data transformation utility functions."""

from typing import Any

import polars as pl


def flatten_vehicle_positions(
    feed: Any,
) -> pl.DataFrame:
    """
    Flatten a GTFS Realtime VehiclePositions protobuf feed.

    Args:
        feed (google.transit.gtfs_realtime_pb2.FeedMessage):
            Decoded GTFS Realtime protobuf feed containing VehiclePositions.

    Returns:
        pl.DataFrame: Flattened vehicle records containing trip, vehicle,
            position and status fields.
    """
    records = []

    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        vehicle_position = entity.vehicle

        trip = vehicle_position.trip
        vehicle = vehicle_position.vehicle
        position = vehicle_position.position

        records.append({
            "entity_id": entity.id,
            "trip_id": trip.trip_id,
            "route_id": trip.route_id,
            "direction_id": (
                trip.direction_id
                if trip.HasField("direction_id")
                else None
            ),
            "start_date": trip.start_date,
            "start_time": trip.start_time,
            "schedule_relationship": (
                trip.schedule_relationship
                if trip.HasField("schedule_relationship")
                else None
            ),
            "vehicle_id": vehicle.id,
            "latitude": (
                position.latitude
                if vehicle_position.HasField("position")
                else None
            ),
            "longitude": (
                position.longitude
                if vehicle_position.HasField("position")
                else None
            ),
            "bearing": (
                position.bearing
                if vehicle_position.HasField("position")
                and position.HasField("bearing")
                else None
            ),
            "speed": (
                position.speed
                if vehicle_position.HasField("position")
                and position.HasField("speed")
                else None
            ),
            "current_stop_sequence": (
                vehicle_position.current_stop_sequence
                if vehicle_position.HasField("current_stop_sequence")
                else None
            ),
            "stop_id": (
                vehicle_position.stop_id
                if vehicle_position.HasField("stop_id")
                else None
            ),
            "current_status": (
                vehicle_position.current_status
                if vehicle_position.HasField("current_status")
                else None
            ),
            "timestamp": (
                vehicle_position.timestamp
                if vehicle_position.HasField("timestamp")
                else None
            ),
            "congestion_level": (
                vehicle_position.congestion_level
                if vehicle_position.HasField("congestion_level")
                else None
            ),
            "occupancy_status": (
                vehicle_position.occupancy_status
                if vehicle_position.HasField("occupancy_status")
                else None
            ),
        })

    # Infer column types from every record, not just the first 100.
    # A field can be empty in the first 100 entities and set later,
    # which otherwise fails with "could not append value".
    return pl.DataFrame(records, infer_schema_length=None)


def flatten_trip_updates(
    feed: Any,
) -> pl.DataFrame:
    """
    Flatten a GTFS Realtime TripUpdates protobuf feed.

    Produces one record per stop-time update.

    Args:
        feed (google.transit.gtfs_realtime_pb2.FeedMessage):
            Decoded GTFS Realtime protobuf feed containing TripUpdates.

    Returns:
        pl.DataFrame: Flattened stop-time update records containing
            trip-level, vehicle-level and stop-level fields.
    """
    records = []

    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        trip_update = entity.trip_update
        trip = trip_update.trip
        vehicle = trip_update.vehicle

        for stop_update in trip_update.stop_time_update:

            arrival_time = (
                stop_update.arrival.time
                if stop_update.HasField("arrival")
                and stop_update.arrival.HasField("time")
                else None
            )

            departure_time = (
                stop_update.departure.time
                if stop_update.HasField("departure")
                and stop_update.departure.HasField("time")
                else None
            )

            records.append({
                "entity_id": entity.id,
                "trip_id": trip.trip_id,
                "route_id": trip.route_id,
                "start_date": trip.start_date,
                "start_time": trip.start_time,
                "vehicle_id": vehicle.id,
                "trip_timestamp": (
                    trip_update.timestamp
                    if trip_update.HasField("timestamp")
                    else None
                ),
                "trip_delay_seconds": (
                    trip_update.delay
                    if trip_update.HasField("delay")
                    else None
                ),
                "stop_id": stop_update.stop_id,
                "stop_sequence": (
                    stop_update.stop_sequence
                    if stop_update.HasField("stop_sequence")
                    else None
                ),
                "stop_schedule_relationship": stop_update.schedule_relationship,
                "arrival_time": arrival_time,
                "arrival_delay_seconds": (
                    stop_update.arrival.delay
                    if stop_update.HasField("arrival")
                    and stop_update.arrival.HasField("delay")
                    else None
                ),
                "departure_time": departure_time,
                "departure_delay_seconds": (
                    stop_update.departure.delay
                    if stop_update.HasField("departure")
                    and stop_update.departure.HasField("delay")
                    else None
                ),
            })

    # Infer column types from every record, not just the first 100.
    # A field can be empty in the first 100 stop updates and set later,
    # which otherwise fails with "could not append value".
    return pl.DataFrame(records, infer_schema_length=None)


def derive_missing_direction_id(
    vehicle_positions_df: pl.DataFrame,
    static_trips_df: pl.DataFrame,
) -> pl.DataFrame:
    """
    Fill missing direction_id using the corresponding scheduled trip.

    Args:
        vehicle_positions_df (pl.DataFrame):
            VehiclePositions DataFrame containing trip_id and direction_id.

        static_trips_df (pl.DataFrame):
            Static GTFS trips DataFrame containing trip_id and direction_id.

    Returns:
        pl.DataFrame: A new VehiclePositions DataFrame with missing
            direction_id values filled from the static trips DataFrame.

    Raises:
        ValueError: If the static trips DataFrame contains duplicate trip IDs.
        ValueError: If required columns are missing.
    """
    required_columns = {"trip_id", "direction_id"}

    if not required_columns.issubset(vehicle_positions_df.columns):
        raise ValueError(
            "VehiclePositions must contain trip_id and direction_id."
        )

    if not required_columns.issubset(static_trips_df.columns):
        raise ValueError(
            "Static trips must contain trip_id and direction_id."
        )

    if static_trips_df.select(
        pl.col("trip_id").is_duplicated().any()
    ).item():
        raise ValueError("Static trips must have unique trip_id values.")

    direction_mapping = static_trips_df.select(
        "trip_id",
        pl.col("direction_id").alias("__static_direction_id"),
    )

    result = (
        vehicle_positions_df
        .with_row_index("__row_order")
        .join(
            direction_mapping,
            on="trip_id",
            how="left",
        )
        .with_columns(
            pl.coalesce(
                [
                    pl.col("direction_id"),
                    pl.col("__static_direction_id"),
                ]
            ).alias("direction_id")
        )
        .sort("__row_order")
        .drop(
            [
                "__row_order",
                "__static_direction_id",
            ]
        )
    )

    return result
