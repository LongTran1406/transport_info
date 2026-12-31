"""Gold dim_date: one row per calendar day."""

import logging
from datetime import date

import polars as pl

logger = logging.getLogger(__name__)


def transform_dim_date(
    first_date: date,
    last_date: date,
) -> pl.DataFrame:
    """
    Build the date dimension: every day from first_date to last_date.

    It reads no data. The values are worked out from the calendar, so BI can
    group facts by weekday, weekend or month without date functions.

    Join facts on service_date, which is the Sydney day a trip belongs to,
    not the UTC day.

    Args:
        first_date (date): First day to include.
        last_date (date): Last day to include.

    Returns:
        pl.DataFrame: One row per day with service_date, day_name,
            is_weekend, month and year.

    Example:
        service_date=2026-12-18, day_name=Friday, is_weekend=false,
        month=12, year=2026
    """

    dim_df = pl.DataFrame(
        {
            "service_date": pl.date_range(
                first_date,
                last_date,
                interval="1d",
                eager=True,
            )
        }
    ).with_columns(
        pl.col("service_date").dt.strftime("%A").alias("day_name"),
        # Polars numbers weekdays from Monday = 1 to Sunday = 7.
        (pl.col("service_date").dt.weekday() >= 6).alias("is_weekend"),
        pl.col("service_date").dt.month().alias("month"),
        pl.col("service_date").dt.year().alias("year"),
    )

    logger.info(
        "dim_date: %d days from %s to %s",
        dim_df.height,
        first_date,
        last_date,
    )

    return dim_df
