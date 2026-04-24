"""
PySpark Batch Cleaning Job — Cleans raw NYC Taxi CSV data.

This script:
1. Reads raw CSV files from data/raw/
2. Performs data quality checks and cleaning
3. Engineers useful features (hour of day, day of week, trip duration)
4. Saves cleaned data to data/cleaned/ in Parquet format
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType,
    TimestampType, StringType
)
import os
import sys

# ── Configuration ──────────────────────────────────────────────
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
RAW_DATA_DIR = os.path.join(PROJECT_ROOT, 'data', 'raw')
CLEANED_DATA_DIR = os.path.join(PROJECT_ROOT, 'data', 'cleaned')
os.makedirs(CLEANED_DATA_DIR, exist_ok=True)

# ── Schema Definition ─────────────────────────────────────────
# Explicit schema for Yellow Taxi CSV to avoid inference issues
TAXI_SCHEMA = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("tpep_pickup_datetime", TimestampType(), True),
    StructField("tpep_dropoff_datetime", TimestampType(), True),
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", DoubleType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("airport_fee", DoubleType(), True),
])


def create_spark_session():
    """Create and return a SparkSession."""
    spark = (
        SparkSession.builder
        .appName("NYC-Taxi-Data-Cleaning")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_raw_data(spark):
    """Load all raw CSV files from the data/raw directory."""
    csv_pattern = os.path.join(RAW_DATA_DIR, "yellow_tripdata_*.csv")
    print(f"Loading raw data from: {csv_pattern}")

    df = (
        spark.read
        .option("header", "true")
        .schema(TAXI_SCHEMA)
        .csv(csv_pattern)
    )

    row_count = df.count()
    print(f"Loaded {row_count:,} raw rows")
    return df


def profile_data(df, label=""):
    """Print quick data quality profile."""
    print(f"\n{'=' * 50}")
    print(f"  Data Profile {label}")
    print(f"{'=' * 50}")
    print(f"  Total rows:     {df.count():,}")
    print(f"  Total columns:  {len(df.columns)}")

    # Null counts per column
    print("\n  Null Counts:")
    null_counts = df.select([
        F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns
    ]).collect()[0]
    for col_name in df.columns:
        nc = null_counts[col_name]
        if nc > 0:
            print(f"    {col_name}: {nc:,}")

    # Basic stats for key numeric columns
    print("\n  Key Column Stats:")
    df.select("fare_amount", "trip_distance", "passenger_count", "total_amount") \
      .summary("count", "min", "max", "mean") \
      .show()


def clean_data(df):
    """
    Apply cleaning rules to remove bad data and engineer features.
    
    Cleaning Rules:
    1. Remove rows where fare_amount <= 0 (negative or zero fares)
    2. Remove rows where trip_distance <= 0 (impossible trips)
    3. Remove rows where passenger_count is null or <= 0
    4. Remove rows where pickup/dropoff datetime is null
    5. Remove rows with total_amount <= 0
    6. Cap extreme outliers (fare > $500, distance > 200 miles)
    
    Feature Engineering:
    - trip_duration_minutes: computed from pickup/dropoff times
    - pickup_hour: hour of the day (0-23)
    - pickup_day_of_week: day of the week (1=Sunday, 7=Saturday)
    - is_rush_hour: boolean flag for 7-9 AM and 4-7 PM
    - is_weekend: boolean flag for Saturday/Sunday
    """
    print("\nApplying cleaning rules...")

    # Count before cleaning
    before = df.count()

    # ── Step 1: Remove clearly invalid rows ────────────────────
    df_clean = (
        df
        .filter(F.col("fare_amount") > 0)
        .filter(F.col("fare_amount") <= 500)
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("trip_distance") <= 200)
        .filter(F.col("passenger_count") > 0)
        .filter(F.col("total_amount") > 0)
        .filter(F.col("tpep_pickup_datetime").isNotNull())
        .filter(F.col("tpep_dropoff_datetime").isNotNull())
    )

    # ── Step 2: Feature Engineering ────────────────────────────
    df_clean = (
        df_clean
        # Trip duration in minutes
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60
        )
        # Remove negative or impossibly long durations (> 4 hours)
        .filter(F.col("trip_duration_minutes") > 0)
        .filter(F.col("trip_duration_minutes") <= 240)
        # Pickup hour (0–23)
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        # Day of week (1=Sunday … 7=Saturday)
        .withColumn("pickup_day_of_week", F.dayofweek("tpep_pickup_datetime"))
        # Rush hour flag: 7-9 AM or 4-7 PM
        .withColumn(
            "is_rush_hour",
            ((F.col("pickup_hour") >= 7) & (F.col("pickup_hour") <= 9)) |
            ((F.col("pickup_hour") >= 16) & (F.col("pickup_hour") <= 19))
        )
        # Weekend flag
        .withColumn(
            "is_weekend",
            F.col("pickup_day_of_week").isin([1, 7])  # Sunday=1, Saturday=7
        )
    )

    after = df_clean.count()
    removed = before - after
    pct = (removed / before * 100) if before > 0 else 0
    print(f"  Removed {removed:,} invalid rows ({pct:.1f}%)")
    print(f"  Clean dataset: {after:,} rows")

    return df_clean


def save_cleaned_data(df):
    """Save cleaned DataFrame to Parquet format."""
    output_path = os.path.join(CLEANED_DATA_DIR, "taxi_cleaned.parquet")
    print(f"\nSaving cleaned data to: {output_path}")

    (
        df.coalesce(4)
        .write
        .mode("overwrite")
        .parquet(output_path)
    )
    print("  Saved successfully!")
    return output_path


# ── Main ───────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("  PySpark NYC Taxi Data Cleaning Pipeline")
    print("=" * 60)

    spark = create_spark_session()

    # 1. Load raw data
    df_raw = load_raw_data(spark)

    # 2. Profile raw data (before cleaning)
    profile_data(df_raw, label="(RAW — Before Cleaning)")

    # 3. Clean data
    df_clean = clean_data(df_raw)

    # 4. Profile cleaned data (after cleaning)
    # profile_data(df_clean, label="(CLEANED — After Cleaning)")

    # 5. Save
    output_path = save_cleaned_data(df_clean)

    print(f"\n{'=' * 60}")
    print(f"  Pipeline Complete!")
    print(f"  Cleaned data at: {output_path}")
    print(f"{'=' * 60}")

    spark.stop()


if __name__ == "__main__":
    main()
