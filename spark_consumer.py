# spark_consumer.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, FloatType

# Define the schema matching what the producer sends
schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperature", FloatType(), True),
    StructField("timestamp", StringType(), True)
])

# Create a Spark session with the Kafka connector package
spark = SparkSession.builder \
    .appName("TemperatureMonitor") \
    .master("local[*]") \
    .config("spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

# Suppress verbose Spark logs
spark.sparkContext.setLogLevel("WARN")

print("✅ Spark session started. Listening for temperature data...")

# Read streaming data from the Kafka topic
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "temperature-readings") \
    .option("startingOffsets", "latest") \
    .load()

# Kafka delivers data as binary bytes in 'value' column → parse to JSON
parsed_stream = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Flag readings above 40°C as ALERT
alert_stream = parsed_stream.withColumn(
    "status",
    col("temperature") > 40
).withColumnRenamed("status", "is_alert")

# Print results to console every micro-batch
query = alert_stream.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
