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
        "exception_type": pl.Int64,
    }

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # GTFS dates are YYYYMMDD strings. Polars cannot cast String to Date,
    # so parse them with an explicit format instead.
    date_columns = ["date"]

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

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for calendar_dates.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    validation_results = [
        cast_issues,
        date_issues,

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
