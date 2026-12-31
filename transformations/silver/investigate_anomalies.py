import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, round

spark = (
    SparkSession.builder
    .appName("InvestigateTaxiAnomalies")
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

df = spark.read.format("delta").load(
    "s3a://taxi-lakehouse/bronze/yellow_taxi"
)

print("NEGATIVE FARES BY PAYMENT TYPE")

(
    df.filter(col("fare_amount") < 0)
    .groupBy("payment_type")
    .agg(
        count("*").alias("records"),
        round(col("payment_type"), 0).alias("payment_type_id")
    )
    .orderBy("payment_type")
    .show()
)

print("SAMPLE NEGATIVE FARE RECORDS")

df.filter(col("fare_amount") < 0).select(
    "VendorID",
    "payment_type",
    "fare_amount",
    "total_amount",
    "trip_distance",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime"
).show(10, truncate=False)

spark.stop()
