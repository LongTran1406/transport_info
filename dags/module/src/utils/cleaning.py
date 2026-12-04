
"""Polars DataFrame cleaning utility functions."""

from typing import Any, Literal, Mapping, Sequence

import polars as pl


def normalize_empty_values(df: pl.DataFrame) -> pl.DataFrame:
    """
    Convert empty strings and whitespace-only values into NULL.

    Args:
        df (pl.DataFrame): Input Polars DataFrame to clean.

    Returns:
        pl.DataFrame: A new DataFrame with empty string values replaced
            by NULL. Non-string columns remain unchanged.
    """
    expressions = [
        pl.when(pl.col(column).str.strip_chars() == "")
        .then(None)
        .otherwise(pl.col(column))
        .alias(column)
        for column, dtype in df.schema.items()
        if dtype == pl.String
    ]

    return df.with_columns(expressions)


def trim_string_columns(
    df: pl.DataFrame,
    columns: Sequence[str],
) -> pl.DataFrame:
    """
    Remove leading and trailing whitespace from selected string columns.

    Args:
        df (pl.DataFrame): Input Polars DataFrame to clean.
        columns (Sequence[str]): Names of the string columns to trim.

    Returns:
        pl.DataFrame: A new DataFrame with selected string columns trimmed.

    Raises:
        ValueError: If a specified column does not exist or is not a string.
    """
    for column in columns:
        if column not in df.columns:
            raise ValueError(f"Column does not exist: {column}")

        if df.schema[column] != pl.String:
            raise ValueError(f"Column is not a string: {column}")

    return df.with_columns([
        pl.col(column).str.strip_chars()
        for column in columns
    ])


def cast_column_types(
    df: pl.DataFrame,
    type_mapping: Mapping[str, Any],
    strict: bool = True,
) -> pl.DataFrame:
    """
    Cast columns to their expected Polars data types.

    Args:
        df (pl.DataFrame): Input Polars DataFrame to clean.
        type_mapping (Mapping[str, Any]): Mapping of column names to
            target Polars data types, e.g.
            {"latitude": pl.Float64, "timestamp": pl.Int64}.
        strict (bool): If True, raise when a value cannot be converted.
            If False, values that cannot be converted become null.
            Use validate_castable() first to record which rows failed.

    Returns:
        pl.DataFrame: A new DataFrame with converted column types.

    Raises:
        ValueError: If a specified column does not exist.
        (TypeError, ComputeError): If a value cannot be converted.
    """
    missing = set(type_mapping) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    return df.with_columns([
        pl.col(column).cast(dtype, strict=strict)
        for column, dtype in type_mapping.items()
    ])


def convert_unix_timestamps(
    df: pl.DataFrame,
    columns: Sequence[str],
) -> pl.DataFrame:
    """
    Convert Unix timestamps in seconds into UTC timestamps.

    Args:
        df (pl.DataFrame): Input Polars DataFrame to clean.
        columns (Sequence[str]): Names of columns containing Unix
            timestamps in seconds.

    Returns:
        pl.DataFrame: A new DataFrame with converted UTC timestamps.

    Raises:
        ValueError: If a specified column does not exist.
        (TypeError, ComputeError): If a timestamp cannot be converted.
    """
    missing = set(columns) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    return df.with_columns([
        pl.from_epoch(
            pl.col(column),
            time_unit="s",
        )
        .dt.replace_time_zone("UTC")
        .alias(column)
        for column in columns
    ])


def deduplicate_records(
    df: pl.DataFrame,
    key_columns: Sequence[str],
    keep: Literal["first", "last"] = "last",
    order_by: str | None = None,
) -> pl.DataFrame:
    """
    Remove duplicate records based on specified key columns.

    Args:
        df (pl.DataFrame): Input Polars DataFrame to clean.
        key_columns (Sequence[str]): Columns used to identify duplicates.
        keep (Literal["first", "last"]): Which duplicate record to retain.
            Defaults to "last".
        order_by (str | None): Optional column used to sort records
            before deduplication, e.g. a timestamp column.

    Returns:
        pl.DataFrame: A new DataFrame containing unique records.

    Raises:
        ValueError: If key_columns is empty or a specified column
            does not exist.
    """
    if not key_columns:
        raise ValueError("At least one key column is required.")

    required_columns = set(key_columns)

    if order_by is not None:
        required_columns.add(order_by)

    missing = required_columns - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    result = df

    if order_by is not None:
        result = result.sort(order_by, maintain_order=True)

    return result.unique(
        subset=list(key_columns),
        keep=keep,
        maintain_order=True,
    )
