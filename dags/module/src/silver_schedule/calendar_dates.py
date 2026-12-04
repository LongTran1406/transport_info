"""Silver transformation for the GTFS calendar_dates table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "service_id",
    "date",
    "exception_type",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = []


def transform_calendar_dates(
    df: pl.DataFrame,
    required_columns: list[str] = [
        "service_id",
        "date",
        "exception_type",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the calendar_dates table.

    Args:
        df (pl.DataFrame): Raw calendar_dates DataFrame read from Bronze.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid calendar_dates records.
            - Quarantined calendar_dates records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "calendar_dates: optional columns not in feed: %s",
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
        "date": pl.Date,
        "exception_type": pl.Int64,
    }

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for calendar_dates.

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
            ["service_id", "date"],
        ),

        validate_allowed_values(
            df,
            {
                "exception_type": [1, 2],
            },
        ),
    ]

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Ensure YYYYMMDD source dates are correctly parsed into DATE.
    # Verify whether the existing cast_column_types() supports this format.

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

    logger.info("Valid calendar_dates records: %d", len(valid_df))
    logger.info(
        "Quarantined calendar_dates records: %d",
        len(quarantined_df),
    )

    logger.info(
        "First 5 valid calendar_dates records:\n%s",
        valid_df.head(5),
    )
    logger.info(
        "First 5 quarantined calendar_dates records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
