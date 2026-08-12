# src/pipelines/aggregate_bookings.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def booking_summary_by_destination(
    bookings: DataFrame,
    properties: DataFrame,
) -> DataFrame:
    """
    Joins silver bookings with properties to compute per-destination metrics.

    DataFrame logic:
    - INNER JOIN bookings and properties on property_id
    - GROUP BY destination_id
    - Compute: total_bookings, avg_stay_nights, total_revenue, avg_booking_value

    Args:
        bookings:   Silver bookings DataFrame.
        properties: Properties DataFrame.

    Returns:
        DataFrame with one row per destination_id and aggregated metrics.
    """
    return (
        bookings.alias("b")
        .join(properties.alias("p"), on="property_id", how="inner")
        .groupBy(F.col("p.destination_id").alias("destination_id"))
        .agg(
            F.count(F.col("b.booking_id")).alias("total_bookings"),
            F.round(F.avg(F.col("b.stay_duration")), 1).alias("avg_stay_nights"),
            F.round(F.sum(F.col("b.total_amount")), 2).alias("total_revenue"),
            F.round(F.avg(F.col("b.total_amount")), 2).alias("avg_booking_value"),
        )
    )


def booking_summary_with_ratings(
    bookings: DataFrame,
    properties: DataFrame,
    reviews: DataFrame,
) -> DataFrame:
    """
    Extends the destination booking summary with review metrics.

    The booking metrics and review metrics are aggregated separately and then
    joined on destination_id to avoid inflating booking totals when a property
    has multiple reviews.
    """
    booking_summary = booking_summary_by_destination(bookings, properties)

    destination_ratings = (
        properties.alias("p")
        .join(reviews.alias("r"), on="property_id", how="left")
        .groupBy(F.col("p.destination_id").alias("destination_id"))
        .agg(
            F.count(F.col("r.review_id")).alias("review_count"),
            F.round(F.avg(F.col("r.rating")), 2).alias("avg_rating"),
        )
    )

    return (
        booking_summary.alias("summary")
        .join(destination_ratings.alias("ratings"), on="destination_id", how="left")
        .select(
            F.col("destination_id"),
            F.col("total_bookings"),
            F.col("avg_stay_nights"),
            F.col("total_revenue"),
            F.col("avg_booking_value"),
            F.coalesce(F.col("review_count"), F.lit(0)).alias("review_count"),
            F.col("avg_rating"),
        )
    )