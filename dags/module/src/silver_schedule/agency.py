"""Silver transformation for the GTFS agency table."""

import logging

import polars as pl

from module.src.utils.cleaning import normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "agency_id",
    "agency_name",
    "agency_url",
    "agency_timezone",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "agency_lang",
]


def transform_agency(
    df: pl.DataFrame,
    required_columns: list[str] = [
        "agency_id",
        "agency_name",
        "agency_url",
        "agency_timezone",
        "agency_lang",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the agency table.

    Args:
        df (pl.DataFrame): Raw agency DataFrame read from Bronze.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid agency records.
            - Quarantined agency records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "agency: optional columns not in feed: %s",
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

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for agency.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    validation_results = [
        validate_required_values(
            df,
            required_columns,
        ),

        validate_unique_keys(
            df,
            ["agency_id"],
        ),
    ]

    if "agency_lang" in df.columns:
        validation_results.append(
            validate_allowed_values(
                df,
                {
                    "agency_lang": ["EN"],
                },
            )
        )

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # TODO: Validate agency_url format.
    # No existing building block covers URL format validation.

    # TODO: Validate agency_timezone against IANA timezones.
    # No existing building block covers timezone validation.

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

    logger.info("Valid agency records: %d", len(valid_df))
    logger.info("Quarantined agency records: %d", len(quarantined_df))

    logger.info("First 5 valid agency records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined agency records:\n%s",
        quarantined_df.head(5),
    )
    return valid_df, quarantined_df
