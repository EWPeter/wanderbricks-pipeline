from pyspark.sql import Row
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from src.pipelines.aggregate_bookings import (
    booking_summary_by_destination,
    booking_summary_with_ratings,
)

class TestBookingSummaryWithRatings:
    """Tests for the extended gold summary with ratings."""

    def test_ratings_are_included(self, spark):
        bookings = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001", stay_duration=5, total_amount=500.0),
        ])
        properties = spark.createDataFrame([
            Row(property_id="P001", destination_id="D001", title="Beach House"),
        ])
        reviews = spark.createDataFrame([
            Row(review_id="R001", property_id="P001", rating=4.5, user_id="U001"),
            Row(review_id="R002", property_id="P001", rating=3.5, user_id="U002"),
        ])
        result = booking_summary_with_ratings(bookings, properties, reviews)
        row = result.collect()[0]
        assert row["review_count"] == 2
        assert row["avg_rating"] == 4.0

    def test_no_reviews_returns_null_rating(self, spark):
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType
        bookings = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001", stay_duration=3, total_amount=300.0),
        ])
        properties = spark.createDataFrame([
            Row(property_id="P001", destination_id="D001", title="Beach House"),
        ])
        review_schema = StructType([
            StructField("review_id", StringType()),
            StructField("property_id", StringType()),
            StructField("rating", DoubleType()),
            StructField("user_id", StringType()),
        ])
        reviews = spark.createDataFrame([], review_schema)
        result = booking_summary_with_ratings(bookings, properties, reviews)
        row = result.collect()[0]
        assert row["review_count"] == 0
        assert row["avg_rating"] is None