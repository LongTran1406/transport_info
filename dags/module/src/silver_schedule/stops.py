"""Silver transformation for the GTFS stops table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_allowed_values, validate_castable, validate_foreign_keys, validate_numeric_ranges, validate_required_values, validate_unique_keys

logger = logging.getLogger(__name__)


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
            {
                "location_type": [0, 1, 2, 3, 4],
                **(
                    {"wheelchair_boarding": [0, 1, 2]}
                    if "wheelchair_boarding" in df.columns
                    else {}
                ),
            },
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
