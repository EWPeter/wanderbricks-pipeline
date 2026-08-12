# scripts/explore_wanderbricks.py

from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("dev_personal").getOrCreate()

# List all tables in the wanderbricks schema
print("=== Wanderbricks Tables ===")
spark.catalog.listTables("samples.wanderbricks")

# Preview bookings
print("\n=== Sample Bookings ===")
spark.table("samples.wanderbricks.bookings").show(5, truncate=False)

# Preview properties
print("\n=== Sample Properties ===")
spark.table("samples.wanderbricks.properties").show(5, truncate=False)

# Quick stats
print("\n=== Quick Stats ===")
booking_count = spark.table("samples.wanderbricks.bookings").count()
property_count = spark.table("samples.wanderbricks.properties").count()
print(f"Total bookings: {booking_count}")
print(f"Total properties: {property_count}")