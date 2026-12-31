import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

spark = (
    SparkSession.builder
    .appName("NYCTaxiDataQualityProfile")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://host.docker.internal:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

path = "s3a://taxi-lakehouse/bronze/yellow_taxi"
df = spark.read.format("delta").load(path)

quality = df.agg(
    count("*").alias("total_records"),

    count(when(col("VendorID").isNull(), True)).alias("null_vendor"),
    count(when(col("tpep_pickup_datetime").isNull(), True)).alias("null_pickup"),
    count(when(col("tpep_dropoff_datetime").isNull(), True)).alias("null_dropoff"),
    count(when(col("trip_distance").isNull(), True)).alias("null_distance"),
    count(when(col("fare_amount").isNull(), True)).alias("null_fare"),
    count(when(col("total_amount").isNull(), True)).alias("null_total"),

    count(when(
        col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime"),
        True
    )).alias("invalid_trip_time"),

    count(when(col("trip_distance") < 0, True)).alias("negative_distance"),
    count(when(col("trip_distance") == 0, True)).alias("zero_distance"),
    count(when(col("fare_amount") < 0, True)).alias("negative_fare"),
    count(when(col("total_amount") < 0, True)).alias("negative_total")
)

print("NYC TAXI DATA QUALITY PROFILE")
quality.show(truncate=False)

spark.stop()
