"""Gold dim_stop: one row per bus stop, with its name and location."""

import logging

import polars as pl

logger = logging.getLogger(__name__)


def transform_dim_stop(
    stops_df: pl.DataFrame,
    existing_dim_df: pl.DataFrame | None,
) -> pl.DataFrame:
    """
    Build the stop dimension from the newest timetable.

    How it is built:

    1. Take every stop in the newest timetable.
    2. Add the stops that are in the existing dim_stop but no longer in the
       timetable. Older facts still point to them and need their names.

    When a stop is in both, the newest timetable wins and the old values
    are lost (slowly changing dimension type 1). For example, if a stop is
    moved, its old facts also show the new location.

    Args:
        stops_df (pl.DataFrame): Silver stops table from the newest
            schedule run.
        existing_dim_df (pl.DataFrame | None): The dim_stop written by the
            previous run, or None the first time.

    Returns:
        pl.DataFrame: One row per stop with stop_id, stop_name, stop_lat,
            stop_lon, parent_station and wheelchair_boarding
            (0 = no information, 1 = possible, 2 = not possible).

    Example:
        stop_id=2145520, stop_name=Finlayson, Liverpool-Parramatta Twy,
        stop_lat=-33.816661, stop_lon=150.972825, parent_station=null,
        wheelchair_boarding=0
    """

    # --------------------------------------------------
    # 1. STOPS IN THE NEWEST TIMETABLE
    # --------------------------------------------------

    dim_df = stops_df.select(
        "stop_id",
        "stop_name",
        "stop_lat",
        "stop_lon",
        "parent_station",
        "wheelchair_boarding",
    )

    # --------------------------------------------------
    # 2. KEEP STOPS THAT LEFT THE TIMETABLE
    # --------------------------------------------------

    removed_count = 0

    if existing_dim_df is not None:

        # Anti join: existing stops that are not in the newest timetable.
        removed_df = existing_dim_df.select(dim_df.columns).join(
            dim_df,
            on="stop_id",
            how="anti",
        )

        removed_count = removed_df.height

        # A column that is all null can be typed Null, so allow types to be
        # widened when combining.
        dim_df = pl.concat([dim_df, removed_df], how="vertical_relaxed")

    logger.info(
        "dim_stop: %d stops, %d of them no longer in the timetable",
        dim_df.height,
        removed_count,
    )

    return dim_df.sort("stop_id")
