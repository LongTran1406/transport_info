"""Silver transformation for the GTFS routes table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_foreign_keys, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "route_id",
    "agency_id",
    "route_type",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "route_short_name",
    "route_long_name",
    "route_desc",
    "route_color",
    "route_text_color",
]


def transform_routes(
    df: pl.DataFrame,
    agency_df: pl.DataFrame,
    required_columns: list[str] = [
        "route_id",
        "agency_id",
        "route_short_name",
        "route_long_name",
        "route_desc",
        "route_type",
        "route_color",
        "route_text_color",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the routes table.

    Args:
        df (pl.DataFrame): Raw routes DataFrame read from Bronze.
        agency_df (pl.DataFrame): Valid agency DataFrame used for foreign-key validation.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid route records.
            - Quarantined route records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "routes: optional columns not in feed: %s",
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
        "route_type": pl.Int64,
    }

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for routes.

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
            ["route_id"],
        ),

        validate_allowed_values(
            df,
            {
                "route_type": [700],
            },
        ),

        validate_foreign_keys(
            df,
            "agency_id",
            agency_df,
            "agency_id",
        ),
    ]

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate route_short_name maximum length of 4 characters.
    # No existing building block covers maximum string length validation.

    # TODO: Validate route_color hexadecimal format.
    # No existing building block covers hexadecimal format validation.

    # TODO: Validate route_text_color hexadecimal format.
    # No existing building block covers hexadecimal format validation.

    # TODO: Validate route_color and route_text_color against TfNSW-approved colours.
    # No existing building block covers TfNSW-approved colour validation.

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

    logger.info("Valid routes records: %d", len(valid_df))
    logger.info("Quarantined routes records: %d", len(quarantined_df))

    logger.info("First 5 valid routes records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined routes records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
