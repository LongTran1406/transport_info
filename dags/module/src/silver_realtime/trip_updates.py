"""Silver transformation for the GTFS trip_updates table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, convert_unix_timestamps, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_gtfs_times, validate_numeric_ranges, validate_required_values, validate_schema

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "entity_id",
    "trip_id",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "route_id",
    "start_date",
    "start_time",
    "trip_schedule_relationship",
    "vehicle_id",
    "vehicle_label",
    "license_plate",
    "trip_timestamp",
    "trip_delay_seconds",
    "stop_sequence",
    "stop_id",
    "stop_schedule_relationship",
    "arrival_delay_seconds",
    "arrival_time",
    "departure_delay_seconds",
    "departure_time",
]


def transform_trip_updates(
    df: pl.DataFrame,
    valid_trips_df: pl.DataFrame,
    valid_routes_df: pl.DataFrame,
    valid_stops_df: pl.DataFrame,
    required_columns: list[str] = [
        "entity_id",
        "trip_id",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the trip_updates table.

    Args:
        df (pl.DataFrame): Flattened trip_updates DataFrame decoded from the
            Bronze Protobuf feeds, one row per stop-time update.
        valid_trips_df (pl.DataFrame): Valid static trips DataFrame used to
            flag trip_id.
        valid_routes_df (pl.DataFrame): Valid static routes DataFrame used to
            flag route_id.
        valid_stops_df (pl.DataFrame): Valid static stops DataFrame used to
            flag stop_id.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid trip update stop records.
            - Quarantined trip update stop records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "trip_updates: optional columns not in feed: %s",
            schema["missing_optional"],
        )

    # Only check values in columns that exist.
    required_columns = [c for c in required_columns if c in df.columns]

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
        "trip_timestamp": pl.Int64,
        "trip_delay_seconds": pl.Int64,
        "stop_sequence": pl.Int64,
        "stop_schedule_relationship": pl.Int64,
        "arrival_time": pl.Int64,
        "arrival_delay_seconds": pl.Int64,
        "departure_time": pl.Int64,
        "departure_delay_seconds": pl.Int64,
    }

    # Skip optional columns the feed left out.
    casts = {c: t for c, t in casts.items() if c in df.columns}

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # GTFS dates are YYYYMMDD strings. Polars cannot cast String to Date,
    # so parse them with an explicit format instead.
    date_columns = [c for c in ["start_date"] if c in df.columns]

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
        ]
        + [pl.DataFrame(schema={"row_index": pl.UInt32, "reason": pl.String})],
        how="vertical",
    )

    df = df.with_columns([
        pl.col(column).str.to_date("%Y%m%d", strict=False)
        for column in date_columns
    ])

    # Convert Unix timestamps to UTC timestamps when the columns are present.
    unix_timestamp_columns = [
        c for c in ["trip_timestamp", "arrival_time", "departure_time"]
        if c in df.columns
    ]

    df = convert_unix_timestamps(df, unix_timestamp_columns)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # flatten_trip_updates(feed) has already exploded stop_time_update
    # into one row per stop update. Trip-level and vehicle-level fields
    # are repeated across those rows.

    # Flag whether each ID exists in the static schedule. Realtime data can
    # run ahead of the schedule, so these rows stay in Silver.
    flag_references = {
        "trip_id": valid_trips_df,
        "route_id": valid_routes_df,
        "stop_id": valid_stops_df,
    }

    df = df.with_columns([
        (
            pl.col(column).is_not_null()
            & pl.col(column).is_in(reference_df.get_column(column).drop_nulls())
        ).alias(f"{column}_in_schedule")
        for column, reference_df in flag_references.items()
        if column in df.columns
    ])

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    # stop_schedule_relationship: SCHEDULED=0, SKIPPED=1, NO_DATA=2, UNSCHEDULED=3
    allowed_values = {
        "stop_schedule_relationship": [0, 1, 2, 3],
    }
    allowed_values = {c: v for c, v in allowed_values.items() if c in df.columns}

    numeric_ranges = {
        "stop_sequence": (1, None),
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
    ]

    if "start_time" in df.columns:
        validation_results.append(
            validate_gtfs_times(
                df,
                ["start_time"],
            )
        )

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate trip_schedule_relationship.
    # flatten_trip_updates() does not produce this column yet.

    # TODO: Define a unique key for individual stop updates.
    # entity_id and trip_id alone are not unique at the stop-update row grain.

    # TODO: Add the Bronze ingestion timestamp separately from trip_timestamp.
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

    logger.info("Valid trip_updates records: %d", len(valid_df))
    logger.info("Quarantined trip_updates records: %d", len(quarantined_df))

    logger.info("First 5 valid trip_updates records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined trip_updates records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
