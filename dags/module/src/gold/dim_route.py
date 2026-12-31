"""Gold dim_route: one row per bus route, with its names and operator."""

import logging

import polars as pl

logger = logging.getLogger(__name__)


def transform_dim_route(
    routes_df: pl.DataFrame,
    agency_df: pl.DataFrame,
    existing_dim_df: pl.DataFrame | None,
) -> pl.DataFrame:
    """
    Build the route dimension from the newest timetable.

    How it is built:

    1. Take every route in the newest timetable and add the name of the
       operator that runs it, looked up in agency by agency_id.
    2. Add the routes that are in the existing dim_route but no longer in
       the timetable. Older facts still point to them and need their names.

    When a route is in both, the newest timetable wins and the old values
    are lost (slowly changing dimension type 1). For example, if a route is
    renamed, its old facts also show the new name.

    Join facts on route_id, not on route_short_name: several routes can
    share a short name (three different routes are called "80").

    Args:
        routes_df (pl.DataFrame): Silver routes table from the newest
            schedule run.
        agency_df (pl.DataFrame): Silver agency table from the same run.
        existing_dim_df (pl.DataFrame | None): The dim_route written by the
            previous run, or None the first time.

    Returns:
        pl.DataFrame: One row per route with route_id, route_short_name,
            route_long_name, route_desc, route_color and agency_name.

    Example:
        route_id=2503_80, route_short_name=80,
        route_long_name=Liverpool to Parramatta,
        route_desc=Sydney Buses Network, route_color=00B5EF,
        agency_name=Transit Systems NSW
    """

    # --------------------------------------------------
    # 1. ROUTES IN THE NEWEST TIMETABLE, WITH OPERATOR NAME
    # --------------------------------------------------

    # Left join keeps a route even if its operator is missing from agency.
    dim_df = routes_df.join(
        agency_df.select("agency_id", "agency_name"),
        on="agency_id",
        how="left",
    ).select(
        "route_id",
        "route_short_name",
        "route_long_name",
        "route_desc",
        "route_color",
        "agency_name",
    )

    # --------------------------------------------------
    # 2. KEEP ROUTES THAT LEFT THE TIMETABLE
    # --------------------------------------------------

    removed_count = 0

    if existing_dim_df is not None:

        # Anti join: existing routes that are not in the newest timetable.
        removed_df = existing_dim_df.select(dim_df.columns).join(
            dim_df,
            on="route_id",
            how="anti",
        )

        removed_count = removed_df.height

        # A column that is all null can be typed Null, so allow types to be
        # widened when combining.
        dim_df = pl.concat([dim_df, removed_df], how="vertical_relaxed")

    logger.info(
        "dim_route: %d routes, %d of them no longer in the timetable",
        dim_df.height,
        removed_count,
    )

    return dim_df.sort("route_id")
