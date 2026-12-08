from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("RestaurantAnalytics") \
    .master("local[*]") \
    .getOrCreate()

# Load restaurant data
df = spark.read.csv(
    "data/processed/order_items_enriched.csv",
    header=True,
    inferSchema=True
)

# Display first 5 rows
df.show(5, truncate=False)

# Display column names and data types
df.printSchema()

# Count total records
print("Total records:", df.count())

# Check pricing quality
print("Pricing Quality Summary:")

df.groupBy("IS_PRICING_ANOMALY").count().show()

df.groupBy("PRICING_QUALITY_STATUS").count().show()

# Separate valid records
clean_df = df.filter(
    df.PRICING_QUALITY_STATUS == "VALID"
)

# Separate records requiring investigation
rejected_df = df.filter(
    (df.PRICING_QUALITY_STATUS != "VALID") |
    df.PRICING_QUALITY_STATUS.isNull()
)

# Count records
print("Original records:", df.count())
print("Clean records:", clean_df.count())
print("Rejected records:", rejected_df.count())

# Display rejected records by category
rejected_df.groupBy("PRICING_QUALITY_STATUS").count().show()

spark.stop()