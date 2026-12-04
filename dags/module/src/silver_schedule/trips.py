"""Silver transformation for the GTFS trips table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_foreign_keys, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "route_id",
    "service_id",
    "trip_id",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "shape_id",
    "trip_headsign",
    "direction_id",
    "block_id",
    "wheelchair_accessible",
    "route_direction",
    "trip_note",
]


def transform_trips(
    df: pl.DataFrame,
    valid_routes_df: pl.DataFrame,
    valid_calendar_df: pl.DataFrame,
    valid_calendar_dates_df: pl.DataFrame,
    valid_shapes_df: pl.DataFrame,
    valid_notes_df: pl.DataFrame,
    required_columns: list[str] = [
        "route_id",
        "service_id",
        "trip_id",
        "shape_id",
        "trip_headsign",
        "direction_id",
        "block_id",
        "wheelchair_accessible",
        "route_direction",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the trips table.

    Args:
        df (pl.DataFrame): Raw trips DataFrame read from Bronze.
        valid_routes_df (pl.DataFrame): Valid routes DataFrame used for foreign-key validation.
        valid_calendar_df (pl.DataFrame): Valid calendar DataFrame used for service validation.
        valid_calendar_dates_df (pl.DataFrame): Valid calendar_dates DataFrame used for service validation.
        valid_shapes_df (pl.DataFrame): Valid shapes DataFrame used for foreign-key validation.
        valid_notes_df (pl.DataFrame): Valid notes DataFrame used for foreign-key validation.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid trip records.
            - Quarantined trip records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "trips: optional columns not in feed: %s",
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
        "direction_id": pl.Int64,
        "wheelchair_accessible": pl.Int64,
    }

    # Skip optional columns the feed left out.
    casts = {c: t for c, t in casts.items() if c in df.columns}

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for trips.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    # A service can be defined in either calendar or calendar_dates.
    service_reference_df = pl.concat(
        [
            valid_calendar_df.select("service_id"),
            valid_calendar_dates_df.select("service_id"),
        ],
        how="vertical",
    ).unique()

    allowed_values = {
        "direction_id": [0, 1],
        "wheelchair_accessible": [1, 2],
    }
    allowed_values = {c: v for c, v in allowed_values.items() if c in df.columns}

    validation_results = [
        cast_issues,

        validate_required_values(
            df,
            required_columns,
        ),

        validate_unique_keys(
            df,
            ["trip_id"],
        ),

        validate_allowed_values(
            df,
            allowed_values,
        ),

        validate_foreign_keys(
            df,
            "route_id",
            valid_routes_df,
            "route_id",
        ),

        validate_foreign_keys(
            df,
            "service_id",
            service_reference_df,
            "service_id",
        ),
    ]

    if "shape_id" in df.columns:
        validation_results.append(
            validate_foreign_keys(
                df,
                "shape_id",
                valid_shapes_df,
                "shape_id",
            )
        )

    if "trip_note" in df.columns:
        validation_results.append(
            validate_foreign_keys(
                df,
                "trip_note",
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

    # TODO: Validate trip_headsign maximum length of 18 characters.
    # No existing building block covers maximum string length validation.

    # TODO: Validate block_id against TfNSW feed identifier conventions.
    # No existing building block covers feed identifier convention validation.

    # TODO: Validate route_direction against TfNSW Wayfinding requirements.
    # No existing building block covers Wayfinding validation.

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

    logger.info("Valid trips records: %d", len(valid_df))
    logger.info("Quarantined trips records: %d", len(quarantined_df))

    logger.info("First 5 valid trips records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined trips records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
