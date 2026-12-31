import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, concat_ws, lit

spark = (
    SparkSession.builder
    .appName("NYCTaxiSilverTransformation")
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

BRONZE_PATH = "s3a://taxi-lakehouse/bronze/yellow_taxi"
SILVER_PATH = "s3a://taxi-lakehouse/silver/yellow_taxi"
EXCLUDED_PATH = "s3a://taxi-lakehouse/silver/excluded_records"

print("Reading Bronze Delta table...")

bronze = spark.read.format("delta").load(BRONZE_PATH)

print("Applying data-quality rules...")

reason = concat_ws(
    "|",
    when(col("tpep_pickup_datetime").isNull(), lit("missing_pickup")),
    when(col("tpep_dropoff_datetime").isNull(), lit("missing_dropoff")),
    when(
        col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime"),
        lit("invalid_trip_time")
    ),
    when(col("trip_distance").isNull(), lit("missing_distance")),
    when(col("trip_distance") <= 0, lit("non_positive_distance")),
    when(col("fare_amount").isNull(), lit("missing_fare")),
    when(col("fare_amount") < 0, lit("negative_fare")),
    when(col("total_amount").isNull(), lit("missing_total")),
    when(col("total_amount") < 0, lit("negative_total"))
)

classified = bronze.withColumn("_rejection_reason", reason)

clean = classified.filter(col("_rejection_reason") == "")

excluded = classified.filter(col("_rejection_reason") != "")

print("Writing clean Silver Delta table...")

(
    clean.drop("_rejection_reason")
    .write.format("delta")
    .mode("overwrite")
    .save(SILVER_PATH)
)

print("Writing excluded records Delta table...")

(
    excluded.write
    .format("delta")
    .mode("overwrite")
    .save(EXCLUDED_PATH)
)

print("SILVER TRANSFORMATION COMPLETED")
print("Clean records:", clean.count())
print("Excluded records:", excluded.count())
print("Total Bronze records:", bronze.count())

spark.stop()
