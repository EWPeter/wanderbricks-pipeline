# src/pipelines/transform_bookings.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_bookings(bookings: DataFrame) -> DataFrame:
    """
    Cleans raw Wanderbricks bookings (bronze → silver).

    DataFrame logic:
    - Filters out rows where booking_id or property_id is NULL
    - Calculates stay_duration as nights between check_in and check_out
    - Normalizes status to uppercase
    - Adds an ingestion timestamp

    Args:
        bookings: DataFrame of raw bookings.

    Returns:
        Cleaned DataFrame with added columns:
        stay_duration, status_clean, ingested_at.
    """
    return (
        bookings
        .filter(F.col("booking_id").isNotNull() & F.col("property_id").isNotNull())
        .withColumn("stay_duration", F.datediff(F.col("check_out"), F.col("check_in")))
        .withColumn("status_clean", F.upper(F.col("status")))
        .withColumn("ingested_at", F.current_timestamp())
    )


def flag_long_stays(bookings: DataFrame, threshold: int = 14) -> DataFrame:
    """
    Flags bookings longer than `threshold` nights as long stays.

    Args:
        bookings:  DataFrame containing a `stay_duration` column.
        threshold: Number of nights above which a stay is considered "long".

    Returns:
        DataFrame with added boolean column: is_long_stay.
    """
    return bookings.withColumn(
        "is_long_stay",
        F.when(F.col("stay_duration") > F.lit(threshold), F.lit(True)).otherwise(F.lit(False)),
    )


def flag_high_value(bookings: DataFrame, threshold: float = 1000.0) -> DataFrame:
    """
    Flags bookings where total_amount exceeds `threshold` as high-value.

    Args:
        bookings:  DataFrame containing a `total_amount` column.
        threshold: Dollar amount above which a booking is considered "high value".

    Returns:
        DataFrame with added boolean column: is_high_value.
    """
    return bookings.withColumn(
        "is_high_value",
        F.when(F.col("total_amount") > F.lit(threshold), F.lit(True)).otherwise(F.lit(False)),
    )