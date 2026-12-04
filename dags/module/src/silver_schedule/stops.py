"""Silver transformation for the GTFS stops table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_foreign_keys, validate_numeric_ranges, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "stop_id",
    "stop_name",
    "stop_lat",
    "stop_lon",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "location_type",
    "wheelchair_boarding",
    "parent_station",
]


def transform_stops(
    df: pl.DataFrame,
    required_columns: list[str] = [
        "stop_id",
        "stop_name",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the stops table.

    Args:
        df (pl.DataFrame): Raw stops DataFrame read from Bronze.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid stop records.
            - Quarantined stop records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "stops: optional columns not in feed: %s",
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
        "stop_lat": pl.Float64,
        "stop_lon": pl.Float64,
        "location_type": pl.Int64,
        "wheelchair_boarding": pl.Int64,
    }

    # Skip optional columns the feed left out.
    casts = {c: t for c, t in casts.items() if c in df.columns}

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for stops.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    allowed_values = {
        "location_type": [0, 1, 2, 3, 4],
        "wheelchair_boarding": [0, 1, 2],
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
            ["stop_id"],
        ),

        validate_allowed_values(
            df,
            allowed_values,
        ),

        validate_numeric_ranges(
            df,
            {
                "stop_lat": (-90, 90),
                "stop_lon": (-180, 180),
            },
        ),
    ]

    if "parent_station" in df.columns:
        validation_results.append(
            validate_foreign_keys(
                df,
                "parent_station",
                df,
                "stop_id",
            )
        )

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate circular parent_station relationships.
    # No existing building block covers circular relationship validation.

    # TODO: Validate parent_station hierarchy rules.
    # No existing building block covers parent station hierarchy validation.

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

    logger.info("Valid stops records: %d", len(valid_df))
    logger.info("Quarantined stops records: %d", len(quarantined_df))

    logger.info("First 5 valid stops records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined stops records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
