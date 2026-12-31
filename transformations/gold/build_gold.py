
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    avg,
    min as spark_min,
    max as spark_max,
    date_format,
    hour,
    round as spark_round,
)

# --------------------------------------------------
# 1. Create Spark session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("NYCTaxiGoldTransformation")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "http://host.docker.internal:9000"
    )
    .config(
        "spark.hadoop.fs.s3a.access.key",
        os.environ["MINIO_ROOT_USER"]
    )
    .config(
        "spark.hadoop.fs.s3a.secret.key",
        os.environ["MINIO_ROOT_PASSWORD"]
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------
# 2. Define source and destination paths
# --------------------------------------------------

SILVER_PATH = "s3a://taxi-lakehouse/silver/yellow_taxi"
GOLD_BASE_PATH = "s3a://taxi-lakehouse/gold"

# --------------------------------------------------
# 3. Read Silver data
# --------------------------------------------------

print("Reading Silver Delta table...")

silver = (
    spark.read.format("delta").load(SILVER_PATH)
    .filter(
        (col("tpep_pickup_datetime") >= "2025-01-01") &
        (col("tpep_pickup_datetime") < "2025-02-01")
    )
)

# --------------------------------------------------
# 4. Daily metrics
# --------------------------------------------------

print("Building daily metrics...")

daily_metrics = (
    silver
    .withColumn("pickup_date", col("tpep_pickup_datetime").cast("date"))
    .groupBy("pickup_date")
    .agg(
        count("*").alias("total_trips"),
        spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("average_fare"),
        spark_round(avg("trip_distance"), 2).alias("average_distance"),
        spark_round(avg("passenger_count"), 2).alias("average_passengers"),
        spark_round(spark_min("total_amount"), 2).alias("minimum_fare"),
        spark_round(spark_max("total_amount"), 2).alias("maximum_fare"),
    )
)

daily_metrics.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE_PATH}/daily_metrics"
)

# --------------------------------------------------
# 5. Hourly demand
# --------------------------------------------------

print("Building hourly demand...")

hourly_demand = (
    silver
    .withColumn("pickup_hour", hour("tpep_pickup_datetime"))
    .groupBy("pickup_hour")
    .agg(
        count("*").alias("total_trips"),
        spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("average_fare"),
    )
    .orderBy("pickup_hour")
)

hourly_demand.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE_PATH}/hourly_demand"
)

# --------------------------------------------------
# 6. Payment analysis
# --------------------------------------------------

print("Building payment analysis...")

payment_analysis = (
    silver
    .groupBy("payment_type")
    .agg(
        count("*").alias("total_trips"),
        spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("average_fare"),
    )
    .orderBy("payment_type")
)

payment_analysis.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE_PATH}/payment_analysis"
)

# --------------------------------------------------
# 7. Pickup location metrics
# --------------------------------------------------

print("Building pickup location metrics...")

pickup_location_metrics = (
    silver
    .groupBy("PULocationID")
    .agg(
        count("*").alias("total_trips"),
        spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("average_fare"),
        spark_round(avg("trip_distance"), 2).alias("average_distance"),
    )
    .orderBy(col("total_trips").desc())
)

pickup_location_metrics.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE_PATH}/pickup_location_metrics"
)

# --------------------------------------------------
# 8. Print results
# --------------------------------------------------

print("\nGOLD TRANSFORMATION COMPLETED")

print("Daily metrics:", daily_metrics.count(), "rows")
print("Hourly demand:", hourly_demand.count(), "rows")
print("Payment analysis:", payment_analysis.count(), "rows")
print("Pickup location metrics:", pickup_location_metrics.count(), "rows")

print("\nGold tables saved successfully in MinIO.")

spark.stop()
