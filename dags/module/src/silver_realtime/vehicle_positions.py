"""Silver transformation for the GTFS vehicle_positions table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, convert_unix_timestamps, normalize_empty_values, trim_string_columns
from module.src.utils.transformations import derive_missing_direction_id
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_gtfs_times, validate_numeric_ranges, validate_required_values, validate_schema

logger = logging.getLogger(__name__)

# Columns that must exist in the flattened vehicle_positions table.
SCHEMA_REQUIRED = [
    "entity_id",
    "vehicle_id",
    "trip_id",
    "route_id",
    "direction_id",
    "start_date",
    "start_time",
    "schedule_relationship",
    "latitude",
    "longitude",
    "current_stop_sequence",
    "stop_id",
    "current_status",
    "timestamp",
    "congestion_level",
    "occupancy_status",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "vehicle_label",
    "license_plate",
    "bearing",
    "speed",
    "odometer",
    "occupancy_percentage",
]


def transform_vehicle_positions(
    df: pl.DataFrame,
    valid_trips_df: pl.DataFrame,
    valid_routes_df: pl.DataFrame,
    valid_stops_df: pl.DataFrame,
    required_columns: list[str] = [
        "entity_id",
        "vehicle_id",
        "trip_id",
        "latitude",
        "longitude",
        "timestamp",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the vehicle_positions table.

    Args:
        df (pl.DataFrame): Flattened vehicle_positions DataFrame decoded from
            the Bronze Protobuf feeds.
        valid_trips_df (pl.DataFrame): Valid static trips DataFrame used to
            derive missing direction_id and flag trip_id.
        valid_routes_df (pl.DataFrame): Valid static routes DataFrame used to
            flag route_id.
        valid_stops_df (pl.DataFrame): Valid static stops DataFrame used to
            flag stop_id.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid vehicle position records.
            - Quarantined vehicle position records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "vehicle_positions: optional columns not in feed: %s",
            schema["missing_optional"],
        )

    # Only check values in columns that exist.
    required_columns = [column for column in required_columns if column in df.columns]

    # --------------------------------------------------
    # 1. CLEANING
    # --------------------------------------------------

    df = normalize_empty_values(df)

    string_columns = [
        column
        for column, dtype in df.schema.items()
        if dtype == pl.String
    ]

    df = trim_string_columns(df, string_columns)

    casts = {
        "direction_id": pl.Int64,
        "schedule_relationship": pl.Int64,
        "latitude": pl.Float64,
        "longitude": pl.Float64,
        "bearing": pl.Float64,
        "speed": pl.Float64,
        "odometer": pl.Float64,
        "current_stop_sequence": pl.Int64,
        "current_status": pl.Int64,
        "timestamp": pl.Int64,
        "congestion_level": pl.Int64,
        "occupancy_status": pl.Int64,
        "occupancy_percentage": pl.Int64,
    }

    # Skip optional columns the feed left out.
    casts = {c: t for c, t in casts.items() if c in df.columns}

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # GTFS dates are YYYYMMDD strings. Polars cannot cast String to Date,
    # so parse them with an explicit format instead.
    date_columns = ["start_date"]

    # Record dates that cannot be parsed before parsing turns them into null.
    date_issues = pl.concat(
        [
            df.with_row_index("row_index")
            .filter(
                pl.col(column).is_not_null()
                & pl.col(column).str.to_date("%Y%m%d", strict=False).is_null()
            )
            .select(
                "row_index",
                pl.format(
                    f"Cannot parse {column} as YYYYMMDD: '{{}}'",
                    pl.col(column),
                ).alias("reason"),
            )
            for column in date_columns
        ],
        how="vertical",
    )

    df = df.with_columns([
        pl.col(column).str.to_date("%Y%m%d", strict=False)
        for column in date_columns
    ])

    df = convert_unix_timestamps(df, ["timestamp"])

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # An absent trip schedule_relationship means SCHEDULED (0) in GTFS-RT.
    df = df.with_columns(
        pl.col("schedule_relationship").fill_null(0)
    )

    df = derive_missing_direction_id(
        df,
        valid_trips_df,
    )

    # Flag whether each ID exists in the static schedule. Realtime data can
    # run ahead of the schedule, so these rows stay in Silver.
    df = df.with_columns([
        (
            pl.col("trip_id").is_not_null()
            & pl.col("trip_id").is_in(valid_trips_df.get_column("trip_id").drop_nulls())
        ).alias("trip_id_in_schedule"),
        (
            pl.col("route_id").is_not_null()
            & pl.col("route_id").is_in(valid_routes_df.get_column("route_id").drop_nulls())
        ).alias("route_id_in_schedule"),
        (
            pl.col("stop_id").is_not_null()
            & pl.col("stop_id").is_in(valid_stops_df.get_column("stop_id").drop_nulls())
        ).alias("stop_id_in_schedule"),
    ])

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    # GTFS-RT enums arrive as integer codes. Same allowed sets as before:
    # schedule_relationship: SCHEDULED=0, ADDED=1, CANCELED=3, REPLACEMENT=5
    # current_status: STOPPED_AT=1, IN_TRANSIT_TO=2
    # congestion_level: UNKNOWN_CONGESTION_LEVEL=0 ... SEVERE_CONGESTION=4
    # occupancy_status: MANY_SEATS_AVAILABLE=1, FEW_SEATS_AVAILABLE=2,
    #     STANDING_ROOM_ONLY=3, NO_DATA_AVAILABLE=7
    allowed_values = {
        "direction_id": [0, 1],
        "schedule_relationship": [0, 1, 3, 5],
        "current_status": [1, 2],
        "congestion_level": [0, 1, 2, 3, 4],
        "occupancy_status": [1, 2, 3, 7],
    }
    allowed_values = {c: v for c, v in allowed_values.items() if c in df.columns}

    numeric_ranges = {
        "latitude": (-90, 90),
        "longitude": (-180, 180),
        "current_stop_sequence": (1, None),
        "bearing": (0, 360),
        "speed": (0, None),
        "odometer": (0, None),
        "occupancy_percentage": (0, 100),
    }
    numeric_ranges = {c: r for c, r in numeric_ranges.items() if c in df.columns}

    validation_results = [
        cast_issues,
        date_issues,

        validate_required_values(
            df,
            required_columns,
        ),

        validate_allowed_values(
            df,
            allowed_values,
        ),

        validate_numeric_ranges(
            df,
            numeric_ranges,
        ),

        validate_gtfs_times(
            df,
            ["start_time"],
        ),
    ]

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate that coordinate source precision is at least 6 decimal places.
    # No existing building block covers coordinate precision validation.

    # TODO: Validate bearing < 360 (the upper bound is exclusive).
    # Confirm whether validate_numeric_ranges supports an exclusive upper bound.

    # TODO: Validate current_stop_sequence against stop_times using trip_id and
    # stop_sequence together.
    # The existing validate_foreign_keys() does not support this composite lookup.

    # TODO: Define a unique key for vehicle-position observations.
    # vehicle_id alone is not unique across feed snapshots.

    # TODO: Add the Bronze ingestion timestamp separately from the vehicle-reported timestamp.
    # The ingestion timestamp is not part of the current flattened table schema.

    # --------------------------------------------------
    # 5. QUARANTINE
    # --------------------------------------------------

    valid_df, quarantined_df = quarantine_invalid_rows(
        df,
        validation_results,
    )

    # --------------------------------------------------
    # 6. LOGGING
    # --------------------------------------------------

    logger.info("Valid vehicle_positions records: %d", len(valid_df))
    logger.info("Quarantined vehicle_positions records: %d", len(quarantined_df))

    logger.info("First 5 valid vehicle_positions records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined vehicle_positions records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
