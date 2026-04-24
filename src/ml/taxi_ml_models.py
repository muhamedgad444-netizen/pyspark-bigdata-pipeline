"""
Spark MLlib — Fare Prediction (Regression) & Pickup Hotspots (Clustering)

This script loads the cleaned taxi data and trains two models:
1. Random Forest Regression  → predict fare_amount
2. K-Means Clustering        → find pickup hotspots by LocationID
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pyspark.ml import Pipeline
import os

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
CLEANED_DATA_DIR = os.path.join(PROJECT_ROOT, 'data', 'cleaned', 'taxi_cleaned.parquet')
MODELS_DIR = os.path.join(PROJECT_ROOT, 'models')
RESULTS_DIR = os.path.join(PROJECT_ROOT, 'data', 'results')
os.makedirs(MODELS_DIR, exist_ok=True)
os.makedirs(RESULTS_DIR, exist_ok=True)


def create_spark():
    spark = (SparkSession.builder
        .appName("NYC-Taxi-MLlib")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def train_fare_prediction(df):
    print("\n" + "=" * 60)
    print("  MODEL 1: Random Forest Regression (Fare Prediction)")
    print("=" * 60)

    feature_cols = [
        "trip_distance", "trip_duration_minutes", "passenger_count",
        "pickup_hour", "pickup_day_of_week", "PULocationID", "DOLocationID"
    ]
    df_ml = df.select(feature_cols + ["fare_amount"]).dropna().filter(F.col("fare_amount") > 0)
    print(f"  Training samples: {df_ml.count():,}")

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withStd=True, withMean=False)
    rf = RandomForestRegressor(featuresCol="scaled_features", labelCol="fare_amount", numTrees=50, maxDepth=8, seed=42)
    pipeline = Pipeline(stages=[assembler, scaler, rf])

    train_df, test_df = df_ml.randomSplit([0.8, 0.2], seed=42)
    print(f"  Train: {train_df.count():,}  |  Test: {test_df.count():,}")
    print("  Training...")
    model = pipeline.fit(train_df)

    predictions = model.transform(test_df)
    rmse = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="rmse").evaluate(predictions)
    r2 = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="r2").evaluate(predictions)
    mae = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="mae").evaluate(predictions)

    print(f"\n  RMSE: ${rmse:.2f}  |  MAE: ${mae:.2f}  |  R²: {r2:.4f}")

    rf_model = model.stages[-1]
    importances = rf_model.featureImportances.toArray()
    print("\n  Feature Importances:")
    for name, imp in sorted(zip(feature_cols, importances), key=lambda x: -x[1]):
        print(f"    {name:30s} → {imp:.4f}")

    model.write().overwrite().save(os.path.join(MODELS_DIR, "fare_prediction_rf"))
    predictions.select("trip_distance", "trip_duration_minutes", "passenger_count",
        "pickup_hour", "fare_amount", "prediction").coalesce(1).write.mode("overwrite").parquet(
        os.path.join(RESULTS_DIR, "fare_predictions.parquet"))
    return rmse, r2, mae


def train_hotspot_clustering(df):
    print("\n" + "=" * 60)
    print("  MODEL 2: K-Means Clustering (Pickup Hotspots)")
    print("=" * 60)

    zone_stats = (df.groupBy("PULocationID").agg(
        F.count("*").alias("total_rides"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("trip_duration_minutes").alias("avg_duration"),
        F.avg("passenger_count").alias("avg_passengers"),
        F.avg(F.col("is_rush_hour").cast("int")).alias("rush_hour_pct"),
    ).filter(F.col("total_rides") >= 100).dropna())

    print(f"  Zones: {zone_stats.count()}")

    feature_cols = ["total_rides", "avg_fare", "avg_distance", "avg_duration", "avg_passengers", "rush_hour_pct"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withStd=True, withMean=False)
    kmeans = KMeans(featuresCol="scaled_features", predictionCol="cluster", k=5, seed=42, maxIter=20)
    pipeline = Pipeline(stages=[assembler, scaler, kmeans])

    model = pipeline.fit(zone_stats)
    result = model.transform(zone_stats)

    silhouette = ClusteringEvaluator(featuresCol="scaled_features", predictionCol="cluster").evaluate(result)
    print(f"\n  Silhouette Score: {silhouette:.4f}")

    result.groupBy("cluster").agg(
        F.count("*").alias("num_zones"), F.sum("total_rides").alias("total_rides"),
        F.avg("avg_fare").alias("mean_fare"), F.avg("avg_distance").alias("mean_distance"),
    ).orderBy("cluster").show(truncate=False)

    result.select("PULocationID", "total_rides", "avg_fare", "avg_distance",
        "avg_duration", "rush_hour_pct", "cluster").coalesce(1).write.mode("overwrite").parquet(
        os.path.join(RESULTS_DIR, "pickup_hotspots.parquet"))
    model.write().overwrite().save(os.path.join(MODELS_DIR, "hotspot_kmeans"))
    return silhouette


def main():
    print("=" * 60)
    print("  Spark MLlib — NYC Taxi ML Pipeline")
    print("=" * 60)
    spark = create_spark()
    df = spark.read.parquet(CLEANED_DATA_DIR)
    print(f"  Loaded {df.count():,} cleaned rows")

    rmse, r2, mae = train_fare_prediction(df)
    silhouette = train_hotspot_clustering(df)

    print(f"\n  ALL MODELS TRAINED!")
    print(f"  Fare: RMSE=${rmse:.2f}, R²={r2:.4f}")
    print(f"  Hotspots: Silhouette={silhouette:.4f}")
    spark.stop()


if __name__ == "__main__":
    main()
