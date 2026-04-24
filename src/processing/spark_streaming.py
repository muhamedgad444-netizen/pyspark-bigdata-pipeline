"""
Spark Structured Streaming — Consumes taxi rides from Kafka topic.

Reads JSON messages from the 'taxi-rides' Kafka topic, parses them,
and computes a rolling aggregation (rides per minute by zone).
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "taxi-rides"
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
CHECKPOINT_DIR = os.path.join(PROJECT_ROOT, 'data', 'checkpoints', 'streaming')
os.makedirs(CHECKPOINT_DIR, exist_ok=True)

RIDE_SCHEMA = StructType([
    StructField("VendorID", StringType(), True),
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", StringType(), True),
    StructField("trip_distance", StringType(), True),
    StructField("PULocationID", StringType(), True),
    StructField("DOLocationID", StringType(), True),
    StructField("fare_amount", StringType(), True),
    StructField("total_amount", StringType(), True),
])


def main():
    print("=" * 60)
    print("  Spark Structured Streaming — Kafka Consumer")
    print("=" * 60)

    spark = (SparkSession.builder
        .appName("NYC-Taxi-Streaming")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .config("spark.driver.memory", "2g")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # Read from Kafka
    raw_stream = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load())

    # Parse JSON values
    parsed = (raw_stream
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json(F.col("json_str"), RIDE_SCHEMA).alias("ride"))
        .select(
            F.col("ride.PULocationID").cast(IntegerType()).alias("PULocationID"),
            F.col("ride.fare_amount").cast(DoubleType()).alias("fare_amount"),
            F.col("ride.trip_distance").cast(DoubleType()).alias("trip_distance"),
            F.col("ride.passenger_count").cast(IntegerType()).alias("passenger_count"),
            F.current_timestamp().alias("processing_time"),
        )
        .filter(F.col("fare_amount") > 0))

    # Rolling aggregation: rides per zone in 1-minute windows
    agg_stream = (parsed
        .withWatermark("processing_time", "2 minutes")
        .groupBy(
            F.window("processing_time", "1 minute"),
            "PULocationID"
        )
        .agg(
            F.count("*").alias("ride_count"),
            F.avg("fare_amount").alias("avg_fare"),
            F.sum("fare_amount").alias("total_revenue"),
        ))

    # Write to console for demo
    query = (agg_stream.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .start())

    print("  Streaming started. Press Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
