from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import col, when
from pyspark.sql.functions import round

# Create Spark Session
spark = SparkSession.builder \
    .appName("Lab1-FileStreamBasics") \
    .master("spark://localhost:7077")  \
    .getOrCreate()

# Set log level to reduce noise
spark.sparkContext.setLogLevel("WARN")

# Define schema explicitly (required for file streams)
orders_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read streaming data from JSON files
orders_stream = spark.readStream \
    .format("json") \
    .schema(orders_schema) \
    .option("maxFilesPerTrigger", 1) \
    .load("file:///opt/spark/data/data/input")

print("Schema of streaming DataFrame:")
orders_stream.printSchema()


# Filter: Keep only high-value orders (amount > 100)
high_value_orders = orders_stream.filter(col("amount") > 100)

# Alternative syntax (SQL-style string expression)
# high_value_orders = orders_stream.filter("amount > 100")

print("Filtered stream created - orders above $100")

# Business Rule: Route orders by category to different fulfillment centers
categorized_orders = high_value_orders.withColumn(
    "order_category",
    when(col("amount") > 300, "Premium")
    .when(col("amount") > 150, "Standard")
    .otherwise("Basic")
)

print("Categorization added: Premium/Standard/Basic")
# Add tax calculation (10%)
orders_with_tax = categorized_orders.withColumn(
    "tax",
    round(col("amount") * 0.10, 2)
)

# Select final output columns
final_orders = orders_with_tax.select(
    col("order_id"),
    col("customer_id"),
    col("product"),
    col("amount"),
    col("tax"),
    col("order_category"),
    col("timestamp")
)

print("Tax calculated and final columns selected")
print("\n" + "=" * 60)
print("TRANSFORMATION PIPELINE COMPLETE")
print("=" * 60)
# Write stream to console for monitoring
query = final_orders.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .option("checkpointLocation", "/opt/spark/data/data/checkpoint/lab1") \
    .start()

print("\n" + "=" * 60)
print("STREAMING QUERY IS NOW RUNNING")
print("=" * 60)
print("Monitoring: /opt/spark/data/data/input/")
print("Waiting for order files...")
print("Watch the output below as files arrive")
print("=" * 60 + "\n")

# Keep query running
query.awaitTermination()
