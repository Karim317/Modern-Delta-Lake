import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = (
    SparkSession.builder
    .appName("NYCTaxiBronzeIngestion")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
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

SOURCE_PATH = (
    "s3a://taxi-lakehouse/raw/yellow_tripdata_2025-01.parquet"
)

BRONZE_PATH = "s3a://taxi-lakehouse/bronze/yellow_taxi"

print("Reading raw NYC Taxi data from MinIO...")

df = spark.read.parquet(SOURCE_PATH)

print("Adding ingestion metadata...")

bronze_df = (
    df
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("yellow_tripdata_2025-01.parquet"))
)

print("Writing Bronze Delta table...")

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .save(BRONZE_PATH)
)

print("Bronze ingestion completed!")
print("Total records:", bronze_df.count())
print("Total columns:", len(bronze_df.columns))
print("Bronze location:", BRONZE_PATH)

spark.stop()
