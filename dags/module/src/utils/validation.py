
"""DataFrame validation utility functions."""

import re
from typing import Any, Mapping, Sequence

import polars as pl


def validate_schema(
    df: pl.DataFrame,
    required_columns: Sequence[str],
    optional_columns: Sequence[str] = (),
) -> dict[str, list[str]]:
    """
    Check whether the DataFrame contains the expected columns.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        required_columns (Sequence[str]): Columns that must exist.
        optional_columns (Sequence[str]): Columns that may be missing.

    Returns:
        dict[str, list[str]]: Missing optional column names.
            Raises ValueError if required columns are missing.
    """
    missing_required = [
        column for column in required_columns
        if column not in df.columns
    ]

    missing_optional = [
        column for column in optional_columns
        if column not in df.columns
    ]

    if missing_required:
        raise ValueError(
            f"Missing required columns: {missing_required}"
        )

    return {
        "missing_optional": missing_optional
    }


def validate_required_values(
    df: pl.DataFrame,
    columns: Sequence[str],
) -> pl.DataFrame:
    """
    Identify rows with missing values in required columns.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        columns (Sequence[str]): Columns that must contain values.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    missing = set(columns) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    issues = []

    indexed_df = df.with_row_index("__row_index")

    for column in columns:
        invalid_rows = (
            indexed_df
            .filter(pl.col(column).is_null())
            .select(
                pl.col("__row_index").alias("row_index"),
                pl.lit(
                    f"Missing required value: {column}"
                ).alias("reason"),
            )
        )

        issues.append(invalid_rows)

    if not issues:
        return pl.DataFrame(
            schema={
                "row_index": pl.UInt32,
                "reason": pl.String,
            }
        )

    return pl.concat(issues, how="vertical")


def validate_castable(
    df: pl.DataFrame,
    type_mapping: Mapping[str, Any],
) -> pl.DataFrame:
    """
    Identify rows whose values cannot be converted to the target type.

    Run this on the uncast DataFrame, before cast_column_types(strict=False),
    so the original value can be reported in the reason.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        type_mapping (Mapping[str, Any]): Mapping of column names to
            target Polars data types, as passed to cast_column_types().

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    missing = set(type_mapping) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    issues = []

    indexed_df = df.with_row_index("__row_index")

    for column, dtype in type_mapping.items():
        invalid_rows = (
            indexed_df
            .filter(
                pl.col(column).is_not_null()
                & pl.col(column).cast(dtype, strict=False).is_null()
            )
            .select(
                pl.col("__row_index").alias("row_index"),
                pl.format(
                    f"Cannot cast {column} to {dtype}: '{{}}'",
                    pl.col(column).cast(pl.String),
                ).alias("reason"),
            )
        )

        issues.append(invalid_rows)

    if not issues:
        return pl.DataFrame(
            schema={
                "row_index": pl.UInt32,
                "reason": pl.String,
            }
        )

    return pl.concat(issues, how="vertical")


def validate_allowed_values(
    df: pl.DataFrame,
    allowed_values: Mapping[str, Sequence[Any]],
) -> pl.DataFrame:
    """
    Identify values outside the permitted values for each column.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        allowed_values (Mapping[str, Sequence[Any]]):
            Mapping of column names to their permitted values.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    missing = set(allowed_values) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    issues = []

    indexed_df = df.with_row_index("__row_index")

    for column, allowed in allowed_values.items():

        invalid_rows = (
            indexed_df
            .filter(
                pl.col(column).is_not_null()
                & ~pl.col(column).is_in(allowed)
            )
            .select(
                pl.col("__row_index").alias("row_index"),
                pl.concat_str(
                    [
                        pl.lit(f"Invalid value in {column}: "),
                        pl.col(column).cast(pl.String),
                    ]
                ).alias("reason"),
            )
        )

        issues.append(invalid_rows)

    if not issues:
        return pl.DataFrame(
            schema={
                "row_index": pl.UInt32,
                "reason": pl.String,
            }
        )

    return pl.concat(issues, how="vertical")


def validate_numeric_ranges(
    df: pl.DataFrame,
    ranges: Mapping[
        str,
        tuple[float | None, float | None]
    ],
) -> pl.DataFrame:
    """
    Identify numeric values outside their permitted ranges.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        ranges (Mapping[str, tuple[float | None, float | None]]):
            Mapping of column names to (minimum, maximum) values.
            Use None for an unbounded minimum or maximum.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    missing = set(ranges) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    issues = []

    indexed_df = df.with_row_index("__row_index")

    for column, (minimum, maximum) in ranges.items():

        numeric_values = pl.col(column).cast(
            pl.Float64,
            strict=False,
        )

        invalid_mask = (
            pl.col(column).is_not_null()
            & numeric_values.is_null()
        )

        if minimum is not None:
            invalid_mask = (
                invalid_mask
                | (
                    numeric_values.is_not_null()
                    & (numeric_values < minimum)
                )
            )

        if maximum is not None:
            invalid_mask = (
                invalid_mask
                | (
                    numeric_values.is_not_null()
                    & (numeric_values > maximum)
                )
            )

        invalid_rows = (
            indexed_df
            .filter(invalid_mask)
            .select(
                pl.col("__row_index").alias("row_index"),
                pl.lit(
                    f"Value outside permitted range: {column}"
                ).alias("reason"),
            )
        )

        issues.append(invalid_rows)

    if not issues:
        return pl.DataFrame(
            schema={
                "row_index": pl.UInt32,
                "reason": pl.String,
            }
        )

    return pl.concat(issues, how="vertical")


def validate_unique_keys(
    df: pl.DataFrame,
    key_columns: Sequence[str],
) -> pl.DataFrame:
    """
    Identify records with duplicate primary or composite keys.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        key_columns (Sequence[str]): Columns forming the unique key.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    if not key_columns:
        raise ValueError("At least one key column is required.")

    missing = set(key_columns) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    invalid_rows = (
        df
        .with_row_index("__row_index")
        .filter(
            pl.struct(key_columns).is_duplicated()
        )
        .select(
            pl.col("__row_index").alias("row_index"),
            pl.lit(
                f"Duplicate key: {list(key_columns)}"
            ).alias("reason"),
        )
    )

    return invalid_rows


def validate_foreign_keys(
    df: pl.DataFrame,
    foreign_key: str,
    reference_df: pl.DataFrame,
    reference_key: str,
) -> pl.DataFrame:
    """
    Identify foreign key values that do not exist in the reference DataFrame.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        foreign_key (str): Foreign key column in the input DataFrame.
        reference_df (pl.DataFrame): DataFrame containing valid reference IDs.
        reference_key (str): Column containing valid reference IDs.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    if foreign_key not in df.columns:
        raise ValueError(f"Missing column: {foreign_key}")

    if reference_key not in reference_df.columns:
        raise ValueError(f"Missing reference column: {reference_key}")

    valid_keys = reference_df.get_column(reference_key).drop_nulls()

    invalid_rows = (
        df
        .with_row_index("__row_index")
        .filter(
            pl.col(foreign_key).is_not_null()
            & ~pl.col(foreign_key).is_in(valid_keys)
        )
        .select(
            pl.col("__row_index").alias("row_index"),
            pl.lit(
                f"Invalid foreign key: {foreign_key}"
            ).alias("reason"),
        )
    )

    return invalid_rows


def validate_sequence_order(
    df: pl.DataFrame,
    group_columns: Sequence[str],
    order_column: str,
) -> pl.DataFrame:
    """
    Identify records that violate ascending sequence order within groups.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        group_columns (Sequence[str]): Columns used to group related records.
        order_column (str): Column that must increase within each group.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    if not group_columns:
        raise ValueError("At least one group column is required.")

    required_columns = set(group_columns) | {order_column}

    missing = required_columns - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    indexed_df = (
        df
        .with_row_index("__row_index")
        .with_columns(
            pl.col(order_column)
            .shift(1)
            .over(group_columns)
            .alias("__previous_value")
        )
    )

    invalid_rows = (
        indexed_df
        .filter(
            pl.col(order_column).is_not_null()
            & pl.col("__previous_value").is_not_null()
            & (
                pl.col(order_column)
                < pl.col("__previous_value")
            )
        )
        .select(
            pl.col("__row_index").alias("row_index"),
            pl.lit(
                f"Invalid sequence order: {order_column}"
            ).alias("reason"),
        )
    )

    return invalid_rows


def validate_gtfs_times(
    df: pl.DataFrame,
    columns: Sequence[str],
) -> pl.DataFrame:
    """
    Validate GTFS time values using HH:MM:SS format.

    Allows hours greater than 24, as permitted by the GTFS specification.

    Args:
        df (pl.DataFrame): Input DataFrame to validate.
        columns (Sequence[str]): Columns containing GTFS time values.

    Returns:
        pl.DataFrame: Validation issues containing row_index and reason.
    """
    missing = set(columns) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    pattern = r"^\d+:[0-5]\d:[0-5]\d$"

    issues = []

    indexed_df = df.with_row_index("__row_index")

    for column in columns:

        invalid_rows = (
            indexed_df
            .filter(
                pl.col(column).is_not_null()
                & ~pl.col(column)
                .cast(pl.String)
                .str.contains(pattern)
            )
            .select(
                pl.col("__row_index").alias("row_index"),
                pl.lit(
                    f"Invalid GTFS time format: {column}"
                ).alias("reason"),
            )
        )

        issues.append(invalid_rows)

    if not issues:
        return pl.DataFrame(
            schema={
                "row_index": pl.UInt32,
                "reason": pl.String,
            }
        )

    return pl.concat(issues, how="vertical")


def quarantine_invalid_rows(
    df: pl.DataFrame,
    validation_results: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Separate invalid records from valid records using validation results.

    Args:
        df (pl.DataFrame): Original DataFrame containing all records.
        validation_results (pl.DataFrame): Combined validation issues
            containing row_index and reason columns.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]:
            A tuple containing:
            - Valid DataFrame.
            - Quarantined DataFrame with rejection reasons.
    """
    required_columns = {"row_index", "reason"}

    if not required_columns.issubset(validation_results.columns):
        raise ValueError(
            "Validation results must contain row_index and reason."
        )

    reasons = (
        validation_results
        .group_by("row_index", maintain_order=True)
        .agg(
            pl.col("reason")
            .unique(maintain_order=True)
            .alias("quarantine_reasons")
        )
        .rename({
            "row_index": "__row_index"
        })
    )

    indexed_df = df.with_row_index("__row_index")

    valid_df = (
        indexed_df
        .join(
            reasons.select("__row_index"),
            on="__row_index",
            how="anti",
        )
        .sort("__row_index")
        .drop("__row_index")
    )

    quarantined_df = (
        indexed_df
        .join(
            reasons,
            on="__row_index",
            how="inner",
        )
        .sort("__row_index")
        .drop("__row_index")
    )

    return valid_df, quarantined_df