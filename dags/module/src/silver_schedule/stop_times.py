"""Silver transformation for the GTFS stop_times table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_foreign_keys, validate_gtfs_times, validate_numeric_ranges, validate_required_values, validate_sequence_order, validate_unique_keys

logger = logging.getLogger(__name__)


def transform_stop_times(
    df: pl.DataFrame,
    valid_trips_df: pl.DataFrame,
    valid_stops_df: pl.DataFrame,
    valid_notes_df: pl.DataFrame,
    required_columns: list[str] = [
        "trip_id",
        "arrival_time",
        "departure_time",
        "stop_id",
        "stop_sequence",
        "pickup_type",
        "drop_off_type",
        "shape_dist_traveled",
        "timepoint",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the stop_times table.

    Args:
        df (pl.DataFrame): Raw stop_times DataFrame read from Bronze.
        valid_trips_df (pl.DataFrame): Valid trips DataFrame used for foreign-key validation.
        valid_stops_df (pl.DataFrame): Valid stops DataFrame used for foreign-key validation.
        valid_notes_df (pl.DataFrame): Valid notes DataFrame used for foreign-key validation.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid stop_times records.
            - Quarantined stop_times records with rejection reasons.
    """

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
        "stop_sequence": pl.Int64,
        "pickup_type": pl.Int64,
        "drop_off_type": pl.Int64,
        "shape_dist_traveled": pl.Float64,
        "timepoint": pl.Int64,
    }

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for stop_times.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    validation_results = [
        cast_issues,

        validate_required_values(
            df,
            required_columns,
        ),

        validate_unique_keys(
            df,
            ["trip_id", "stop_sequence"],
        ),

        validate_foreign_keys(
            df,
            "trip_id",
            valid_trips_df,
            "trip_id",
        ),

        validate_foreign_keys(
            df,
            "stop_id",
            valid_stops_df,
            "stop_id",
        ),

        validate_allowed_values(
            df,
            {
                "pickup_type": [0, 1, 2, 3],
                "drop_off_type": [0, 1, 2, 3],
                "timepoint": [0, 1],
            },
        ),

        validate_numeric_ranges(
            df,
            {
                "stop_sequence": (1, None),
                "shape_dist_traveled": (0, None),
            },
        ),

        validate_gtfs_times(
            df,
            [
                "arrival_time",
                "departure_time",
            ],
        ),

        validate_sequence_order(
            df,
            ["trip_id"],
            "stop_sequence",
        ),
    ]

    if "stop_note" in df.columns:
        validation_results.append(
            validate_foreign_keys(
                df,
                "stop_note",
                valid_notes_df,
                "note_id",
            )
        )

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate stop_headsign maximum length of 18 characters.
    # No existing building block covers maximum string length validation.

    # TODO: Validate referenced stop_note maximum length of 150 characters.
    # No existing building block covers maximum string length validation.

    # TODO: Validate arrival_time and departure_time progress chronologically
    # within each trip.
    # Existing sequence validation only covers stop_sequence progression.

    # TODO: Required-column presence checking.
    # Not included in the specified stop_times processing flow.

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

    logger.info("Valid stop_times records: %d", len(valid_df))
    logger.info("Quarantined stop_times records: %d", len(quarantined_df))

    logger.info("First 5 valid stop_times records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined stop_times records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
