# tests/unit/test_transform_bookings.py

from datetime import date
from pyspark.sql import Row
from src.pipelines.transform_bookings import clean_bookings, flag_long_stays, flag_high_value


class TestCleanBookings:
    """Tests for the clean_bookings DataFrame transformation."""

    def test_null_booking_id_is_dropped(self, spark):
        df = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001",
                check_in=date(2026, 1, 1), check_out=date(2026, 1, 5),
                status="confirmed", total_amount=500.0),
            Row(booking_id=None, property_id="P002",
                check_in=date(2026, 1, 1), check_out=date(2026, 1, 3),
                status="pending", total_amount=200.0),
        ])
        result = clean_bookings(df)
        assert result.count() == 1
        assert result.collect()[0]["booking_id"] == "B001"

    def test_null_property_id_is_dropped(self, spark):
        df = spark.createDataFrame([
            Row(booking_id="B001", property_id=None,
                check_in=date(2026, 2, 1), check_out=date(2026, 2, 3),
                status="confirmed", total_amount=300.0),
        ])
        result = clean_bookings(df)
        assert result.count() == 0

    def test_stay_duration_is_calculated(self, spark):
        df = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001",
                check_in=date(2026, 3, 1), check_out=date(2026, 3, 8),
                status="confirmed", total_amount=700.0),
        ])
        result = clean_bookings(df)
        assert result.collect()[0]["stay_duration"] == 7

    def test_status_is_uppercased(self, spark):
        df = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001",
                check_in=date(2026, 1, 1), check_out=date(2026, 1, 2),
                status="pending", total_amount=100.0),
        ])
        result = clean_bookings(df)
        assert result.collect()[0]["status_clean"] == "PENDING"

    def test_ingested_at_column_is_added(self, spark):
        df = spark.createDataFrame([
            Row(booking_id="B001", property_id="P001",
                check_in=date(2026, 1, 1), check_out=date(2026, 1, 2),
                status="confirmed", total_amount=100.0),
        ])
        result = clean_bookings(df)
        assert "ingested_at" in result.columns

    def test_empty_source_returns_empty(self, spark):
        from pyspark.sql.types import StructType, StructField, StringType, DateType, DoubleType
        schema = StructType([
            StructField("booking_id", StringType()),
            StructField("property_id", StringType()),
            StructField("check_in", DateType()),
            StructField("check_out", DateType()),
            StructField("status", StringType()),
            StructField("total_amount", DoubleType()),
        ])
        df = spark.createDataFrame([], schema)
        result = clean_bookings(df)
        assert result.count() == 0


class TestFlagLongStays:
    """Tests for the flag_long_stays DataFrame transformation."""

    def test_long_stay_is_flagged(self, spark):
        df = spark.createDataFrame([
            Row(stay_duration=21, booking_id="B001", total_amount=500.0)
        ])
        result = flag_long_stays(df, threshold=14)
        assert result.collect()[0]["is_long_stay"] is True

    def test_short_stay_is_not_flagged(self, spark):
        df = spark.createDataFrame([
            Row(stay_duration=3, booking_id="B002", total_amount=200.0)
        ])
        result = flag_long_stays(df, threshold=14)
        assert result.collect()[0]["is_long_stay"] is False

    def test_exactly_threshold_is_not_flagged(self, spark):
        df = spark.createDataFrame([
            Row(stay_duration=14, booking_id="B003", total_amount=300.0)
        ])
        result = flag_long_stays(df, threshold=14)
        assert result.collect()[0]["is_long_stay"] is False

    def test_custom_threshold(self, spark):
        df = spark.createDataFrame([
            Row(stay_duration=8, booking_id="B004", total_amount=400.0)
        ])
        result = flag_long_stays(df, threshold=7)
        assert result.collect()[0]["is_long_stay"] is True


class TestFlagHighValue:
    """Tests for the flag_high_value DataFrame transformation."""

    def test_high_value_is_flagged(self, spark):
        df = spark.createDataFrame([
            Row(total_amount=1500.0, booking_id="B001", stay_duration=5)
        ])
        result = flag_high_value(df, threshold=1000.0)
        assert result.collect()[0]["is_high_value"] is True

    def test_low_value_is_not_flagged(self, spark):
        df = spark.createDataFrame([
            Row(total_amount=200.0, booking_id="B002", stay_duration=3)
        ])
        result = flag_high_value(df, threshold=1000.0)
        assert result.collect()[0]["is_high_value"] is False

    def test_exactly_threshold_is_not_flagged(self, spark):
        df = spark.createDataFrame([
            Row(total_amount=1000.0, booking_id="B003", stay_duration=4)
        ])
        result = flag_high_value(df, threshold=1000.0)
        assert result.collect()[0]["is_high_value"] is False