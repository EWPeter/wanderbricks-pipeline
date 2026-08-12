from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .serverless()
    .getOrCreate()
)

print("Connected!")