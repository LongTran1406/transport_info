"""Silver transformation for the GTFS notes table."""

import logging

import polars as pl

from module.src.utils.cleaning import normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_required_values, validate_schema, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "note_id",
    "note_text",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = []


def transform_notes(
    df: pl.DataFrame,
    required_columns: list[str] = [
        "note_id",
        "note_text",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the notes table.

    Args:
        df (pl.DataFrame): Raw notes DataFrame read from Bronze.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid notes records.
            - Quarantined notes records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "notes: optional columns not in feed: %s",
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

    # No transformation required for notes.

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
            ["note_id"],
        ),
    ]

    validation_results = pl.concat(
        validation_results,
        how="vertical",
    )

    # --------------------------------------------------
    # 4. ADDITIONAL VALIDATION NOT COVERED
    # --------------------------------------------------

    # No additional validation requirements identified.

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

    logger.info("Valid notes records: %d", len(valid_df))
    logger.info("Quarantined notes records: %d", len(quarantined_df))

    logger.info("First 5 valid notes records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined notes records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
