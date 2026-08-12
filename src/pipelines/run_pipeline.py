from pathlib import Path
import inspect
import sys


if __package__ in (None, ""):
    module_path = globals().get("__file__")
    if module_path is None:
        module_path = inspect.currentframe().f_code.co_filename
    bundle_root = Path(module_path).resolve().parents[2]
    if str(bundle_root) not in sys.path:
        sys.path.insert(0, str(bundle_root))

from src.utils.spark_session import get_spark
from src.pipelines.transform_bookings import clean_bookings, flag_long_stays, flag_high_value
from src.pipelines.aggregate_bookings import booking_summary_with_ratings


def main():
    """Entry point invoked by the Lakeflow Job task."""
    spark = get_spark()

    # ── Bronze: Read raw data ──
    raw_bookings = spark.table("samples.wanderbricks.bookings")
    raw_properties = spark.table("samples.wanderbricks.properties")
    raw_reviews = spark.table("samples.wanderbricks.reviews")

    print(f"Raw bookings count: {raw_bookings.count()}")
    print(f"Raw properties count: {raw_properties.count()}")
    print(f"Raw reviews count: {raw_reviews.count()}")

    # ── Silver: Clean and enrich (pure DataFrame composition) ──
    silver = clean_bookings(raw_bookings)
    silver = flag_long_stays(silver, threshold=14)
    silver = flag_high_value(silver, threshold=1000.0)

    print(f"\nSilver bookings count: {silver.count()}")
    print("\nSample silver bookings:")
    silver.select(
        "booking_id", "property_id", "stay_duration",
        "status_clean", "is_long_stay", "is_high_value",
    ).show(10, truncate=False)

    # ── Gold: Aggregate by destination ──
    gold = booking_summary_with_ratings(silver, raw_properties, raw_reviews)

    print("\nGold — Booking summary by destination with ratings:")
    gold.orderBy("total_revenue", ascending=False).show(20, truncate=False)

    return gold

if __name__ == "__main__":
    main()