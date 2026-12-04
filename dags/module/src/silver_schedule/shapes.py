"""Silver transformation for the GTFS shapes table."""

import logging

import polars as pl

from module.src.utils.cleaning import cast_column_types, normalize_empty_values, trim_string_columns
from module.src.utils.validation import quarantine_invalid_rows, validate_castable, validate_numeric_ranges, validate_required_values, validate_schema, validate_sequence_order, validate_unique_keys

logger = logging.getLogger(__name__)

# Columns that must exist in the file, otherwise the run fails.
SCHEMA_REQUIRED = [
    "shape_id",
    "shape_pt_lat",
    "shape_pt_lon",
    "shape_pt_sequence",
]

# Columns the feed may leave out. Checks on them are skipped when absent.
SCHEMA_OPTIONAL = [
    "shape_dist_traveled",
]


def transform_shapes(
    df: pl.DataFrame,
    required_columns: list[str] = [
        "shape_id",
        "shape_pt_lat",
        "shape_pt_lon",
        "shape_pt_sequence",
    ],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Clean, validate and quarantine records in the shapes table.

    Args:
        df (pl.DataFrame): Raw shapes DataFrame read from Bronze.
        required_columns (list[str]): Columns that must contain values.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            - Valid shape records.
            - Quarantined shape records with rejection reasons.
    """

    # --------------------------------------------------
    # 0. SCHEMA CHECK
    # --------------------------------------------------

    schema = validate_schema(df, SCHEMA_REQUIRED, SCHEMA_OPTIONAL)

    if schema["missing_optional"]:
        logger.info(
            "shapes: optional columns not in feed: %s",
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
        "shape_pt_lat": pl.Float64,
        "shape_pt_lon": pl.Float64,
        "shape_pt_sequence": pl.Int64,
        "shape_dist_traveled": pl.Float64,
    }

    # Skip optional columns the feed left out.
    casts = {c: t for c, t in casts.items() if c in df.columns}

    # Record values that cannot be converted before casting turns them into null.
    cast_issues = validate_castable(df, casts)

    df = cast_column_types(df, casts, strict=False)

    # --------------------------------------------------
    # 2. TRANSFORMATION
    # --------------------------------------------------

    # No transformation required for shapes.

    # --------------------------------------------------
    # 3. VALIDATION
    # --------------------------------------------------

    numeric_ranges = {
        "shape_pt_lat": (-90, 90),
        "shape_pt_lon": (-180, 180),
        "shape_pt_sequence": (0, None),
        "shape_dist_traveled": (0, None),
    }
    numeric_ranges = {c: r for c, r in numeric_ranges.items() if c in df.columns}

    validation_results = [
        cast_issues,

        validate_required_values(
            df,
            required_columns,
        ),

        validate_unique_keys(
            df,
            ["shape_id", "shape_pt_sequence"],
        ),

        validate_numeric_ranges(
            df,
            numeric_ranges,
        ),

        validate_sequence_order(
            df,
            ["shape_id"],
            "shape_pt_sequence",
        ),
    ]

    if "shape_dist_traveled" in df.columns:
        validation_results.append(
            validate_sequence_order(
                df,
                ["shape_id"],
                "shape_dist_traveled",
            )
        )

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

    logger.info("Valid shapes records: %d", len(valid_df))
    logger.info("Quarantined shapes records: %d", len(quarantined_df))

    logger.info("First 5 valid shapes records:\n%s", valid_df.head(5))
    logger.info(
        "First 5 quarantined shapes records:\n%s",
        quarantined_df.head(5),
    )

    return valid_df, quarantined_df
